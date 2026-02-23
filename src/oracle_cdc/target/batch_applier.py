"""PostgreSQL 배치 트랜잭션 적용기.

ChangeEvent를 내부 버퍼에 축적하다가, batch_size에 도달하면
단일 PostgreSQL 트랜잭션으로 일괄 적용합니다.

배치 적용 전략:
    1. 정상 경로 (_apply_batch):
       모든 이벤트를 하나의 트랜잭션에서 실행하고 commit 합니다.
       하나의 commit으로 여러 DML을 처리하므로 처리량(throughput)이 높습니다.

    2. 폴백 경로 (_apply_row_by_row):
       배치 적용이 실패하면(예: 하나의 행에서 제약조건 위반),
       각 이벤트를 개별 트랜잭션으로 적용합니다.
       실패한 개별 이벤트는 건너뛰고 로그에 기록합니다.
       나머지 이벤트는 정상 적용됩니다.

트랜잭션 격리:
    psycopg2 기본 격리 수준(READ COMMITTED)을 사용합니다.
    autocommit=False이므로 명시적 commit/rollback이 필요합니다.

파이프라인 내 위치:
    app._process_changes() → [BatchApplier.add()] → PGWriter.apply_event()

사용 패턴:
    applier = BatchApplier(pg_pool, writer, batch_size=500)
    for event in events:
        applier.add(event)        # batch_size 도달 시 자동 flush
    applier.flush()               # 잔여 이벤트 최종 적용
"""

from __future__ import annotations

import logging
from typing import Any, TYPE_CHECKING

from oracle_cdc.errors import PostgreSQLError
from oracle_cdc.models import ChangeEvent
from oracle_cdc.target.pg_writer import PGWriter
from oracle_cdc.transform.value_converter import convert_row

if TYPE_CHECKING:
    from oracle_cdc.target.pg_conn import PGConnectionPool

logger = logging.getLogger(__name__)


class BatchApplier:
    """Batches ChangeEvents and applies them to PostgreSQL.

    Usage:
        applier = BatchApplier(pg_pool, writer, batch_size=500)
        for event in events:
            applier.add(event)
        applier.flush()  # apply remaining
    """

    def __init__(
        self,
        pg_pool: PGConnectionPool,
        writer: PGWriter,
        batch_size: int = 500,
    ):
        self._pg_pool = pg_pool
        self._writer = writer
        self._batch_size = batch_size
        self._buffer: list[ChangeEvent] = []
        self._applied_count = 0

    def add(self, event: ChangeEvent) -> int | None:
        """Add an event to the batch buffer.

        Returns:
            The last SCN applied if a flush was triggered, else None.
        """
        self._buffer.append(event)
        if len(self._buffer) >= self._batch_size:
            return self.flush()
        return None

    def flush(self) -> int | None:
        """Apply all buffered events to PostgreSQL.

        Returns:
            The last SCN applied, or None if buffer was empty.
        """
        if not self._buffer:
            return None

        batch = self._buffer
        self._buffer = []
        last_scn = batch[-1].scn

        try:
            self._apply_batch(batch)
            self._applied_count += len(batch)
            logger.info(
                "Applied batch of %d events (last SCN=%d, total=%d)",
                len(batch),
                last_scn,
                self._applied_count,
            )
        except Exception:
            logger.warning(
                "Batch apply failed, falling back to row-by-row for %d events",
                len(batch),
            )
            self._apply_row_by_row(batch)
            self._applied_count += len(batch)

        return last_scn

    def _apply_batch(self, events: list[ChangeEvent]) -> None:
        """Apply all events in a single transaction."""
        conn = self._pg_pool.acquire()
        try:
            with conn.cursor() as cur:
                for event in events:
                    converted = convert_row(event.columns)
                    converted_old = convert_row(event.old_columns)
                    self._writer.apply_event(cur, event, converted, converted_old)
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise PostgreSQLError(f"Batch apply failed: {e}") from e
        finally:
            self._pg_pool.release(conn)

    def _apply_row_by_row(self, events: list[ChangeEvent]) -> None:
        """Apply events one at a time, skipping failures."""
        conn = self._pg_pool.acquire()
        try:
            for event in events:
                try:
                    with conn.cursor() as cur:
                        converted = convert_row(event.columns)
                        converted_old = convert_row(event.old_columns)
                        self._writer.apply_event(cur, event, converted, converted_old)
                    conn.commit()
                except Exception as e:
                    conn.rollback()
                    logger.error(
                        "Failed to apply event SCN=%d op=%s table=%s: %s",
                        event.scn,
                        event.operation.value,
                        event.full_table_name,
                        e,
                    )
        finally:
            self._pg_pool.release(conn)

    @property
    def applied_count(self) -> int:
        return self._applied_count

    @property
    def pending_count(self) -> int:
        return len(self._buffer)
