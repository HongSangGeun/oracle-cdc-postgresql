"""PostgreSQL 테이블 기반 체크포인트 저장소 (exactly-once 지원).

_cdc_checkpoint 테이블에 체크포인트를 저장합니다.
DML 적용과 같은 트랜잭션 내에서 체크포인트를 갱신할 수 있어,
"DML 적용 완료 + 체크포인트 미갱신" 상황을 원천 방지합니다.

테이블 구조:
    _cdc_checkpoint (
        id          INTEGER PRIMARY KEY DEFAULT 1,   -- 항상 1 (단일 행)
        last_scn    BIGINT NOT NULL,                 -- 마지막 처리 SCN
        last_timestamp TEXT,                          -- 마지막 처리 시각
        last_xid    TEXT,                             -- 마지막 트랜잭션 ID
        updated_at  TIMESTAMP DEFAULT NOW(),          -- 갱신 시각
        CONSTRAINT single_row CHECK (id = 1)          -- 단일 행 보장
    )

    CHECK (id = 1) 제약조건으로 항상 1개의 행만 존재하도록 합니다.
    INSERT ON CONFLICT DO UPDATE (UPSERT)로 행이 없으면 삽입, 있으면 갱신합니다.

exactly-once 전달 패턴:
    save_in_transaction() 메서드는 외부 트랜잭션의 커서를 받아
    같은 트랜잭션 내에서 체크포인트를 갱신합니다.
    호출자가 DML 적용 + 체크포인트 갱신을 하나의 commit으로 처리하면
    exactly-once가 보장됩니다.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from oracle_cdc.checkpoint.base import CheckpointStore
from oracle_cdc.errors import CheckpointError
from oracle_cdc.models import Checkpoint

if TYPE_CHECKING:
    from oracle_cdc.target.pg_conn import PGConnectionPool

logger = logging.getLogger(__name__)

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
    id          INTEGER PRIMARY KEY DEFAULT 1,
    last_scn    BIGINT NOT NULL,
    last_timestamp TEXT,
    last_xid    TEXT,
    updated_at  TIMESTAMP DEFAULT NOW(),
    CONSTRAINT single_row CHECK (id = 1)
);
"""

_UPSERT_SQL = """
INSERT INTO {table} (id, last_scn, last_timestamp, last_xid, updated_at)
VALUES (1, %(last_scn)s, %(last_timestamp)s, %(last_xid)s, NOW())
ON CONFLICT (id) DO UPDATE SET
    last_scn = EXCLUDED.last_scn,
    last_timestamp = EXCLUDED.last_timestamp,
    last_xid = EXCLUDED.last_xid,
    updated_at = NOW();
"""

_SELECT_SQL = "SELECT last_scn, last_timestamp, last_xid FROM {table} WHERE id = 1;"


class PGCheckpointStore(CheckpointStore):
    """Checkpoint stored in a PostgreSQL table.

    Can save within an external transaction (for exactly-once with DML),
    or autonomously using its own connection.
    """

    def __init__(self, pg_pool: PGConnectionPool, table_name: str = "_cdc_checkpoint"):
        self._pg_pool = pg_pool
        self._table = table_name
        self._ensure_table()

    def _ensure_table(self) -> None:
        """Create the checkpoint table if it doesn't exist."""
        conn = self._pg_pool.acquire()
        try:
            with conn.cursor() as cur:
                cur.execute(_CREATE_TABLE_SQL.format(table=self._table))
            conn.commit()
            logger.debug("Checkpoint table '%s' ensured", self._table)
        except Exception as e:
            conn.rollback()
            raise CheckpointError(
                f"Failed to create checkpoint table: {e}"
            ) from e
        finally:
            self._pg_pool.release(conn)

    def load(self) -> Checkpoint | None:
        conn = self._pg_pool.acquire()
        try:
            with conn.cursor() as cur:
                cur.execute(_SELECT_SQL.format(table=self._table))
                row = cur.fetchone()
            conn.commit()

            if row is None:
                logger.info("No checkpoint found in table '%s'", self._table)
                return None

            cp = Checkpoint(
                last_scn=int(row[0]),
                last_timestamp=row[1],
                last_xid=row[2],
            )
            logger.info("Loaded checkpoint from PG: SCN=%d", cp.last_scn)
            return cp
        except Exception as e:
            conn.rollback()
            raise CheckpointError(f"Failed to load checkpoint: {e}") from e
        finally:
            self._pg_pool.release(conn)

    def save(self, checkpoint: Checkpoint) -> None:
        """Save checkpoint using its own connection/transaction."""
        conn = self._pg_pool.acquire()
        try:
            self.save_in_transaction(conn, checkpoint)
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise CheckpointError(f"Failed to save checkpoint: {e}") from e
        finally:
            self._pg_pool.release(conn)

    def save_in_transaction(self, conn, checkpoint: Checkpoint) -> None:
        """Save checkpoint within an existing transaction (for exactly-once).

        The caller is responsible for committing or rolling back.
        """
        with conn.cursor() as cur:
            cur.execute(
                _UPSERT_SQL.format(table=self._table),
                checkpoint.to_dict(),
            )
        logger.debug("Checkpoint written in transaction: SCN=%d", checkpoint.last_scn)

    def close(self) -> None:
        pass  # Pool lifecycle managed externally
