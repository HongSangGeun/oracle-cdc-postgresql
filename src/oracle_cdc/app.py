"""CDC 메인 오케스트레이터: 폴링 루프와 모듈 간 연결.

이 모듈은 CDC 파이프라인의 모든 구성 요소를 통합하여 메인 폴링 루프를
실행합니다. CDCApp 클래스가 전체 라이프사이클을 관리합니다.

CDCApp 폴링 루프 흐름 (한 사이클):
    ┌─────────────────────────────────────────────────────────┐
    │ 1. LogFileManager.get_current_scn()                     │
    │    → 현재 DB의 SCN을 조회하여 처리 범위 결정             │
    │                                                         │
    │ 2. LogFileManager.find_log_files(start_scn, end_scn)    │
    │    → SCN 범위에 해당하는 redo 로그 파일 탐색             │
    │                                                         │
    │ 3. LogMinerSession.add_log_files() + start()            │
    │    → 로그 파일 등록 후 LogMiner 세션 시작                │
    │                                                         │
    │ 4. LogMinerSession.query_changes()                      │
    │    → V$LOGMNR_CONTENTS에서 DML 변경 조회                │
    │                                                         │
    │ 5. CSFAssembler.add_row()                               │
    │    → 다중 행 SQL_REDO 조립                               │
    │                                                         │
    │ 6. parse_sql_redo()                                     │
    │    → SQL_REDO 문자열 → ChangeEvent 파싱                  │
    │                                                         │
    │ 7. BatchApplier.add() → PGWriter.apply_event()          │
    │    → 값 변환 후 PostgreSQL에 DML 적용                    │
    │                                                         │
    │ 8. CheckpointStore.save()                               │
    │    → 마지막 처리 SCN을 체크포인트에 저장                  │
    └─────────────────────────────────────────────────────────┘

에러 처리:
    - LogMinerError: 경고 로그 후 2배 대기 시간으로 재시도.
    - 기타 예외: 스택 트레이스 로깅 후 재시도.
    - 개별 SQL_REDO 파싱 실패: 해당 이벤트만 건너뛰고 계속 진행.

종료(Graceful Shutdown):
    - stop() 호출(SIGINT/SIGTERM 핸들러) → _running=False 설정
    - 현재 배치의 남은 이벤트를 flush한 후 모든 리소스를 정리합니다.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

from oracle_cdc.checkpoint.base import CheckpointStore
from oracle_cdc.checkpoint.file_store import FileCheckpointStore
from oracle_cdc.checkpoint.pg_store import PGCheckpointStore
from oracle_cdc.config import AppConfig, TableMapping
from oracle_cdc.errors import LogMinerError
from oracle_cdc.models import ChangeEvent, Checkpoint, OperationType
from oracle_cdc.parser.csf_assembler import CSFAssembler
from oracle_cdc.parser.sql_redo_parser import parse_sql_redo
from oracle_cdc.source.log_file_manager import LogFileManager
from oracle_cdc.source.logminer import LogMinerSession
from oracle_cdc.source.oracle_conn import OracleConnectionPool
from oracle_cdc.target.batch_applier import BatchApplier
from oracle_cdc.target.pg_conn import PGConnectionPool
from oracle_cdc.target.pg_writer import PGWriter

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)

# Map LogMiner operation codes to OperationType
_OP_MAP = {
    1: OperationType.INSERT,
    2: OperationType.DELETE,
    3: OperationType.UPDATE,
}


class CDCApp:
    """Main CDC application that orchestrates the full pipeline.

    Flow per iteration:
        1. Determine SCN range (from checkpoint to current)
        2. Find log files covering that range
        3. Start LogMiner session
        4. Read V$LOGMNR_CONTENTS, assemble CSF fragments
        5. Parse SQL_REDO into ChangeEvents
        6. Convert values and apply to PostgreSQL
        7. Update checkpoint
    """

    def __init__(self, config: AppConfig):
        self._config = config
        self._running = False

        # Build table mapping lookup
        self._table_mappings: dict[str, TableMapping] = {
            t.source_full_name: t for t in config.tables
        }

        # Components (initialized in start())
        self._oracle_pool: OracleConnectionPool | None = None
        self._pg_pool: PGConnectionPool | None = None
        self._checkpoint_store: CheckpointStore | None = None
        self._batch_applier: BatchApplier | None = None

    def start(self) -> None:
        """Initialize connections and enter the CDC loop."""
        logger.info("Starting Oracle CDC to PostgreSQL")

        # Initialize Oracle pool
        self._oracle_pool = OracleConnectionPool(self._config.oracle)
        self._oracle_pool.connect()

        # Initialize PG pool
        self._pg_pool = PGConnectionPool(self._config.postgresql)
        self._pg_pool.connect()

        # Initialize checkpoint store
        self._checkpoint_store = self._create_checkpoint_store()

        # Initialize batch applier
        writer = PGWriter(self._table_mappings)
        self._batch_applier = BatchApplier(
            self._pg_pool, writer, self._config.cdc.batch_size
        )

        # Load checkpoint
        checkpoint = self._checkpoint_store.load()
        if checkpoint:
            start_scn = checkpoint.last_scn
            logger.info("Resuming from checkpoint SCN=%d", start_scn)
        else:
            # Start from current SCN
            conn = self._oracle_pool.acquire()
            try:
                lfm = LogFileManager(conn)
                start_scn = lfm.get_current_scn()
            finally:
                self._oracle_pool.release(conn)
            logger.info("No checkpoint found, starting from current SCN=%d", start_scn)

        self._running = True
        self._run_loop(start_scn)

    def stop(self) -> None:
        """Signal the CDC loop to stop gracefully."""
        logger.info("Stopping CDC...")
        self._running = False

    def _run_loop(self, start_scn: int) -> None:
        """Main polling loop."""
        current_scn = start_scn

        while self._running:
            try:
                new_scn = self._poll_once(current_scn)
                if new_scn is not None and new_scn > current_scn:
                    current_scn = new_scn
                else:
                    # No new changes; sleep before next poll
                    time.sleep(self._config.cdc.poll_interval_sec)
            except LogMinerError as e:
                logger.error("LogMiner error: %s. Retrying after delay...", e)
                time.sleep(self._config.cdc.poll_interval_sec * 2)
            except Exception:
                logger.exception("Unexpected error in CDC loop")
                time.sleep(self._config.cdc.poll_interval_sec * 2)

        # Flush remaining events
        if self._batch_applier and self._batch_applier.pending_count > 0:
            last_scn = self._batch_applier.flush()
            if last_scn is not None:
                self._save_checkpoint(last_scn)

        self._cleanup()

    def _poll_once(self, start_scn: int) -> int | None:
        """Execute one poll cycle. Returns the new SCN if changes were applied."""
        conn = self._oracle_pool.acquire()
        try:
            lfm = LogFileManager(conn)
            db_current_scn = lfm.get_current_scn()

            if db_current_scn <= start_scn:
                return None

            # Cap the SCN range
            end_scn = min(
                db_current_scn, start_scn + self._config.cdc.max_scn_range
            )

            # Find log files
            log_files = lfm.find_log_files(start_scn, end_scn)
            if not log_files:
                logger.debug("No log files for SCN range [%d, %d)", start_scn, end_scn)
                return end_scn  # Advance SCN even if no logs (gap)

            # Start LogMiner session
            session = LogMinerSession(conn, self._config.cdc.logminer_options)
            session.add_log_files(log_files)
            session.start(start_scn, end_scn)

            try:
                event_count = self._process_changes(session)
            finally:
                session.end()

            # Flush remaining batch
            last_scn = self._batch_applier.flush()
            final_scn = last_scn if last_scn is not None else end_scn

            if event_count > 0:
                self._save_checkpoint(final_scn)
                logger.info(
                    "Poll complete: %d events, SCN %d -> %d",
                    event_count, start_scn, final_scn,
                )
            else:
                # No events but advance SCN
                self._save_checkpoint(end_scn)

            return final_scn

        finally:
            self._oracle_pool.release(conn)

    def _process_changes(self, session: LogMinerSession) -> int:
        """Read LogMiner contents, assemble CSF, parse, and batch apply.

        Returns the number of events processed.
        """
        assembler = CSFAssembler()
        event_count = 0

        for raw_row in session.query_changes(self._config.tables):
            # CSF assembly
            complete_row = assembler.add_row(raw_row)
            if complete_row is None:
                continue  # Waiting for more CSF fragments

            # Parse SQL_REDO
            sql_redo = complete_row.get("sql_redo")
            if not sql_redo:
                continue

            try:
                event = parse_sql_redo(
                    sql_redo=sql_redo,
                    scn=complete_row["scn"],
                    timestamp=complete_row.get("timestamp"),
                    xid=complete_row.get("xid"),
                    rs_id=complete_row.get("rs_id"),
                    ssn=complete_row.get("ssn"),
                    row_id=complete_row.get("row_id"),
                )
            except Exception as e:
                logger.warning(
                    "Failed to parse SQL_REDO (SCN=%d): %s\n  SQL: %s",
                    complete_row["scn"],
                    e,
                    sql_redo[:200],
                )
                continue

            # Add to batch
            self._batch_applier.add(event)
            event_count += 1

        # Handle any incomplete CSF fragments
        incomplete = assembler.flush()
        for row in incomplete:
            logger.warning(
                "Incomplete CSF fragment dropped (SCN=%d, RS_ID=%s)",
                row.get("scn", 0),
                row.get("rs_id", "?"),
            )

        return event_count

    def _save_checkpoint(self, scn: int) -> None:
        """Save checkpoint with the given SCN."""
        cp = Checkpoint(last_scn=scn)
        self._checkpoint_store.save(cp)

    def _create_checkpoint_store(self) -> CheckpointStore:
        """Factory for checkpoint store based on config."""
        cp_config = self._config.checkpoint
        if cp_config.type == "postgresql":
            return PGCheckpointStore(self._pg_pool, cp_config.pg_table)
        else:
            return FileCheckpointStore(cp_config.file_path)

    def _cleanup(self) -> None:
        """Release all resources."""
        if self._checkpoint_store:
            self._checkpoint_store.close()
        if self._pg_pool:
            self._pg_pool.close()
        if self._oracle_pool:
            self._oracle_pool.close()
        logger.info("CDC shutdown complete")
