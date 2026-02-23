"""PostgreSQL DML 적용기 (멱등성 보장).

ChangeEvent를 받아 PostgreSQL에 INSERT, UPDATE, DELETE를 실행합니다.
psycopg2.sql 모듈로 안전한 SQL을 동적 생성하며, SQL 인젝션을 방지합니다.

멱등성(Idempotency) 전략:
    INSERT → ON CONFLICT (pk) DO UPDATE SET ...
        PK 충돌 시 기존 행을 새 값으로 갱신합니다.
        CDC 프로세스가 재시작되어 동일 이벤트를 재처리해도 결과가 동일합니다.
        모든 컬럼이 PK인 경우 DO NOTHING을 사용합니다.

    UPDATE → SET ... WHERE pk = ...
        WHERE 절에 PK를 사용하여 대상 행을 특정합니다.
        PK 값은 old_columns(변경 전 값)에서 가져옵니다.

    DELETE → DELETE FROM ... WHERE pk = ...
        PK로 삭제 대상을 특정합니다.

컬럼명 대소문자 처리:
    Oracle 컬럼명은 대문자(EMPLOYEE_ID), PostgreSQL은 소문자(employee_id)가 관례입니다.
    이 모듈은 모든 컬럼명을 lower()로 변환하여 PostgreSQL에 적용합니다.

파이프라인 내 위치:
    BatchApplier → [PGWriter.apply_event()] → psycopg2 cursor.execute()
"""

from __future__ import annotations

import logging
from typing import Any, TYPE_CHECKING

from psycopg2 import sql as pg_sql

from oracle_cdc.config import TableMapping
from oracle_cdc.models import ChangeEvent, OperationType

if TYPE_CHECKING:
    import psycopg2.extensions

logger = logging.getLogger(__name__)


class PGWriter:
    """Applies individual DML operations to PostgreSQL."""

    def __init__(self, table_mappings: dict[str, TableMapping]):
        """
        Args:
            table_mappings: Dict of "OWNER.TABLE" -> TableMapping.
        """
        self._mappings = table_mappings

    def apply_event(
        self,
        cur: psycopg2.extensions.cursor,
        event: ChangeEvent,
        converted_columns: dict[str, Any],
        converted_old_columns: dict[str, Any],
    ) -> None:
        """Apply a single ChangeEvent to PostgreSQL.

        Args:
            cur: An open psycopg2 cursor (within a transaction).
            event: The ChangeEvent to apply.
            converted_columns: New column values (Python types).
            converted_old_columns: Old column values for WHERE clause.
        """
        mapping = self._mappings.get(event.full_table_name)
        if mapping is None:
            logger.warning("No mapping for table %s, skipping", event.full_table_name)
            return

        if event.operation == OperationType.INSERT:
            self._do_upsert(cur, mapping, converted_columns)
        elif event.operation == OperationType.UPDATE:
            self._do_update(cur, mapping, converted_columns, converted_old_columns)
        elif event.operation == OperationType.DELETE:
            self._do_delete(cur, mapping, converted_old_columns)

    def _do_upsert(
        self,
        cur: psycopg2.extensions.cursor,
        mapping: TableMapping,
        columns: dict[str, Any],
    ) -> None:
        """INSERT ... ON CONFLICT (pk) DO UPDATE SET ... for idempotency."""
        if not columns:
            return

        col_names = list(columns.keys())
        col_lower = [c.lower() for c in col_names]
        values = [columns[c] for c in col_names]
        pk_lower = [pk.lower() for pk in mapping.primary_key]

        # Build the SQL
        table = pg_sql.Identifier(mapping.target_schema, mapping.target_table)
        cols = pg_sql.SQL(", ").join(pg_sql.Identifier(c) for c in col_lower)
        placeholders = pg_sql.SQL(", ").join(pg_sql.Placeholder() for _ in col_lower)
        pk_cols = pg_sql.SQL(", ").join(pg_sql.Identifier(c) for c in pk_lower)

        # SET clause for ON CONFLICT: update non-PK columns
        non_pk = [c for c in col_lower if c not in pk_lower]
        if non_pk:
            update_set = pg_sql.SQL(", ").join(
                pg_sql.SQL("{} = EXCLUDED.{}").format(
                    pg_sql.Identifier(c), pg_sql.Identifier(c)
                )
                for c in non_pk
            )
            query = pg_sql.SQL(
                "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}"
            ).format(table, cols, placeholders, pk_cols, update_set)
        else:
            # All columns are PK — just ignore on conflict
            query = pg_sql.SQL(
                "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING"
            ).format(table, cols, placeholders, pk_cols)

        cur.execute(query, values)

    def _do_update(
        self,
        cur: psycopg2.extensions.cursor,
        mapping: TableMapping,
        new_columns: dict[str, Any],
        old_columns: dict[str, Any],
    ) -> None:
        """UPDATE ... SET ... WHERE pk = ... ."""
        if not new_columns:
            return

        pk_lower = [pk.lower() for pk in mapping.primary_key]

        # SET clause: new values
        set_cols = [(c.lower(), v) for c, v in new_columns.items()]
        set_clause = pg_sql.SQL(", ").join(
            pg_sql.SQL("{} = {}").format(pg_sql.Identifier(c), pg_sql.Placeholder())
            for c, _ in set_cols
        )
        set_values = [v for _, v in set_cols]

        # WHERE clause: use PK from old_columns (or new_columns if PK unchanged)
        where_parts = []
        where_values = []
        for pk in pk_lower:
            pk_upper = pk.upper()
            val = old_columns.get(pk_upper, old_columns.get(pk, new_columns.get(pk_upper, new_columns.get(pk))))
            where_parts.append(
                pg_sql.SQL("{} = {}").format(pg_sql.Identifier(pk), pg_sql.Placeholder())
            )
            where_values.append(val)

        table = pg_sql.Identifier(mapping.target_schema, mapping.target_table)
        where_clause = pg_sql.SQL(" AND ").join(where_parts)
        query = pg_sql.SQL("UPDATE {} SET {} WHERE {}").format(
            table, set_clause, where_clause
        )

        cur.execute(query, set_values + where_values)

    def _do_delete(
        self,
        cur: psycopg2.extensions.cursor,
        mapping: TableMapping,
        old_columns: dict[str, Any],
    ) -> None:
        """DELETE FROM ... WHERE pk = ... ."""
        pk_lower = [pk.lower() for pk in mapping.primary_key]

        where_parts = []
        where_values = []
        for pk in pk_lower:
            pk_upper = pk.upper()
            val = old_columns.get(pk_upper, old_columns.get(pk))
            where_parts.append(
                pg_sql.SQL("{} = {}").format(pg_sql.Identifier(pk), pg_sql.Placeholder())
            )
            where_values.append(val)

        table = pg_sql.Identifier(mapping.target_schema, mapping.target_table)
        where_clause = pg_sql.SQL(" AND ").join(where_parts)
        query = pg_sql.SQL("DELETE FROM {} WHERE {}").format(table, where_clause)

        cur.execute(query, where_values)
