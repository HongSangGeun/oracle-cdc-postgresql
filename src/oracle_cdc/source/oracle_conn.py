"""Oracle 커넥션 풀 관리 (python-oracledb 기반).

python-oracledb의 ConnectionPool을 래핑하여 CDC 파이프라인에
필요한 연결 관리 기능을 제공합니다.

주요 특징:
    - Thin 모드: Oracle Client 설치 없이 동작 (oracledb 기본 모드).
    - 커넥션 풀링: 매 폴링마다 연결을 생성/해제하지 않고, 풀에서 재사용합니다.
    - 자동 재연결: 연결 실패 시 retry_with_backoff(5회, 지수 백오프)로 재시도합니다.
    - 안전한 종료: close()에서 force=True로 남은 연결을 강제 정리합니다.

사용 흐름:
    pool = OracleConnectionPool(config.oracle)
    pool.connect()                    # 풀 생성 (재시도 포함)
    conn = pool.acquire()             # 풀에서 연결 획득
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT ...")
    finally:
        pool.release(conn)            # 풀에 연결 반환
    pool.close()                      # 종료 시 풀 정리
"""

from __future__ import annotations

import logging

import oracledb

from oracle_cdc.config import OracleConfig
from oracle_cdc.errors import OracleConnectionError, retry_with_backoff

logger = logging.getLogger(__name__)


class OracleConnectionPool:
    """Oracle 데이터베이스 커넥션 풀 매니저.

    oracledb.create_pool()로 생성한 풀을 관리하며,
    acquire/release 패턴으로 연결을 대여/반환합니다.

    CDC 파이프라인에서의 역할:
        - app.py: 매 폴링 사이클마다 acquire()로 연결을 얻어
          LogFileManager와 LogMinerSession에 전달합니다.
        - __main__.py: --check 모드에서 PrereqChecker에 연결을 전달합니다.

    Attributes:
        _config: OracleConfig 설정 객체.
        _pool: oracledb ConnectionPool 인스턴스 (connect() 전에는 None).
    """

    def __init__(self, config: OracleConfig):
        self._config = config
        self._pool: oracledb.ConnectionPool | None = None

    @retry_with_backoff(
        max_retries=5,
        base_delay=2.0,
        retryable_exceptions=(OracleConnectionError,),
    )
    def connect(self) -> None:
        """커넥션 풀을 생성합니다.

        oracledb.create_pool()을 호출하여 min~max 범위의 연결 풀을 생성합니다.
        실패 시 OracleConnectionError를 발생시키며, retry_with_backoff
        데코레이터에 의해 최대 5회 재시도(2→4→8→16→32초 대기)합니다.

        increment=1: 풀이 부족할 때 한 번에 1개씩 연결을 추가합니다.

        Raises:
            OracleConnectionError: 풀 생성 실패 (모든 재시도 소진 후).
        """
        try:
            self._pool = oracledb.create_pool(
                user=self._config.user,
                password=self._config.password,
                dsn=self._config.dsn,
                min=self._config.pool_min,
                max=self._config.pool_max,
                increment=1,
            )
            logger.info("Oracle connection pool created (dsn=%s)", self._config.dsn)
        except oracledb.Error as e:
            raise OracleConnectionError(f"Failed to create Oracle pool: {e}") from e

    def acquire(self) -> oracledb.Connection:
        """풀에서 Oracle 연결을 하나 획득합니다.

        풀에 여유 연결이 없으면 max 한도 내에서 새 연결을 생성합니다.
        max에 도달하면 다른 연결이 반환될 때까지 블로킹됩니다.

        Returns:
            사용 가능한 oracledb.Connection 객체.

        Raises:
            OracleConnectionError: 풀 미초기화 또는 연결 획득 실패.
        """
        if self._pool is None:
            raise OracleConnectionError("Connection pool not initialized")
        try:
            return self._pool.acquire()
        except oracledb.Error as e:
            raise OracleConnectionError(f"Failed to acquire connection: {e}") from e

    def release(self, conn: oracledb.Connection) -> None:
        """사용한 연결을 풀에 반환합니다.

        반환 실패 시 경고 로그만 남기고 예외를 전파하지 않습니다.
        이는 반환 실패가 이미 닫힌 연결 등 복구 불가능한 상황이며,
        풀이 자체적으로 건강하지 않은 연결을 정리하기 때문입니다.

        Args:
            conn: 반환할 oracledb.Connection 객체.
        """
        if self._pool is not None:
            try:
                self._pool.release(conn)
            except oracledb.Error:
                logger.warning("Error releasing connection back to pool", exc_info=True)

    def close(self) -> None:
        """커넥션 풀을 닫고 모든 연결을 정리합니다.

        force=True로 호출하여, 아직 반환되지 않은 연결까지 강제 종료합니다.
        CDC 프로세스 종료(app._cleanup()) 시 호출됩니다.
        """
        if self._pool is not None:
            try:
                self._pool.close(force=True)
                logger.info("Oracle connection pool closed")
            except oracledb.Error:
                logger.warning("Error closing Oracle pool", exc_info=True)
            finally:
                self._pool = None

    @property
    def is_open(self) -> bool:
        """커넥션 풀이 활성 상태인지 반환합니다."""
        return self._pool is not None
