"""PostgreSQL 커넥션 풀 관리 (psycopg2 기반).

psycopg2의 ThreadedConnectionPool을 래핑하여 CDC 타겟 데이터베이스 연결을
관리합니다. Oracle 커넥션 풀(oracle_conn.py)과 동일한 인터페이스 패턴
(connect → acquire → release → close)을 제공합니다.

주요 특징:
    - ThreadedConnectionPool: 멀티스레드 환경에서 안전한 풀.
      CDC는 단일 스레드이지만, 향후 확장 가능성을 고려하여 채택했습니다.
    - autocommit=False: acquire()에서 자동 커밋을 비활성화합니다.
      배치 적용기(batch_applier.py)가 명시적으로 commit/rollback을 관리합니다.
    - 자동 재연결: 풀 생성 실패 시 retry_with_backoff(5회)로 재시도합니다.

사용처:
    - BatchApplier: DML 적용용 연결 획득.
    - PGCheckpointStore: 체크포인트 테이블 CRUD용 연결 획득.
"""

from __future__ import annotations

import logging

import psycopg2
from psycopg2 import pool as pg_pool

from oracle_cdc.config import PostgreSQLConfig
from oracle_cdc.errors import PostgreSQLError, retry_with_backoff

logger = logging.getLogger(__name__)


class PGConnectionPool:
    """Manages a psycopg2 ThreadedConnectionPool."""

    def __init__(self, config: PostgreSQLConfig):
        self._config = config
        self._pool: pg_pool.ThreadedConnectionPool | None = None

    @retry_with_backoff(
        max_retries=5,
        base_delay=2.0,
        retryable_exceptions=(PostgreSQLError,),
    )
    def connect(self) -> None:
        """Create the connection pool."""
        try:
            self._pool = pg_pool.ThreadedConnectionPool(
                minconn=self._config.pool_min,
                maxconn=self._config.pool_max,
                host=self._config.host,
                port=self._config.port,
                dbname=self._config.database,
                user=self._config.user,
                password=self._config.password,
            )
            logger.info(
                "PostgreSQL connection pool created (host=%s, db=%s)",
                self._config.host,
                self._config.database,
            )
        except psycopg2.Error as e:
            raise PostgreSQLError(f"Failed to create PG pool: {e}") from e

    def acquire(self) -> psycopg2.extensions.connection:
        """Get a connection from the pool."""
        if self._pool is None:
            raise PostgreSQLError("Connection pool not initialized")
        try:
            conn = self._pool.getconn()
            conn.autocommit = False
            return conn
        except psycopg2.Error as e:
            raise PostgreSQLError(f"Failed to acquire PG connection: {e}") from e

    def release(self, conn: psycopg2.extensions.connection) -> None:
        """Return a connection to the pool."""
        if self._pool is not None:
            try:
                self._pool.putconn(conn)
            except psycopg2.Error:
                logger.warning("Error releasing PG connection", exc_info=True)

    def close(self) -> None:
        """Close all pool connections."""
        if self._pool is not None:
            try:
                self._pool.closeall()
                logger.info("PostgreSQL connection pool closed")
            except Exception:
                logger.warning("Error closing PG pool", exc_info=True)
            finally:
                self._pool = None

    @property
    def is_open(self) -> bool:
        return self._pool is not None
