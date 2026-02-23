"""Oracle LogMiner CDC 사전 조건 검증기.

CDC를 실행하기 전에 Oracle 데이터베이스가 LogMiner 기반 CDC에 필요한
조건을 충족하는지 사전에 확인합니다. --check 옵션으로 실행하면
이 모듈만 단독으로 동작합니다.

검증 항목 (순서대로):
    1. ARCHIVELOG 모드: Oracle이 redo log를 아카이브하고 있는지 확인.
       NOARCHIVELOG 모드에서는 LogMiner가 과거 변경을 읽을 수 없습니다.
    2. Supplemental Logging: 최소 supplemental logging이 활성화되었는지 확인.
       이것이 없으면 LogMiner SQL_REDO에서 UPDATE/DELETE의 WHERE 절에
       충분한 컬럼 정보가 포함되지 않을 수 있습니다.
    3. 사용자 권한: LOGMINING, SELECT ANY TRANSACTION 권한 및
       SELECT_CATALOG_ROLE 역할이 부여되었는지 확인.
    4. V$ 뷰 접근: V$LOGMNR_CONTENTS, V$LOG, V$LOGFILE, V$ARCHIVED_LOG에
       SELECT 가능한지 확인.

사용 예:
    conn = oracle_pool.acquire()
    checker = PrereqChecker(conn)
    checker.check_all(table_owners=["HR"])  # 실패 시 PrerequisiteError 발생
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from oracle_cdc.errors import PrerequisiteError

if TYPE_CHECKING:
    import oracledb

logger = logging.getLogger(__name__)


class PrereqChecker:
    """Oracle LogMiner CDC 사전 조건 검증기.

    하나의 Oracle 연결을 받아 모든 검증을 수행합니다.
    검증 실패 시 PrerequisiteError를 발생시키며,
    해결 방법을 에러 메시지에 포함합니다.

    Attributes:
        _conn: Oracle 연결 객체 (OracleConnectionPool.acquire()로 획득).
    """

    def __init__(self, conn: oracledb.Connection):
        self._conn = conn

    def check_all(self, table_owners: list[str] | None = None) -> None:
        """모든 사전 조건을 순서대로 검증합니다.

        하나라도 실패하면 즉시 PrerequisiteError를 발생시키고 중단합니다.

        Args:
            table_owners: 대상 테이블 소유자 목록. 제공 시 V$ 뷰 접근 권한도 검증합니다.

        Raises:
            PrerequisiteError: 사전 조건 미충족 시.
        """
        self.check_archivelog_mode()
        self.check_supplemental_logging()
        self.check_logminer_privileges()
        if table_owners:
            self.check_table_access(table_owners)
        logger.info("All Oracle prerequisites passed")

    def check_archivelog_mode(self) -> None:
        """데이터베이스가 ARCHIVELOG 모드인지 확인합니다.

        V$DATABASE.LOG_MODE를 조회하여 'ARCHIVELOG'인지 검증합니다.
        NOARCHIVELOG 모드에서는 redo log가 재사용될 때 이전 내용이 사라져,
        LogMiner가 과거 변경을 읽을 수 없습니다.

        Raises:
            PrerequisiteError: ARCHIVELOG 모드가 아닌 경우.
                해결: SHUTDOWN IMMEDIATE → STARTUP MOUNT → ALTER DATABASE ARCHIVELOG → ALTER DATABASE OPEN
        """
        with self._conn.cursor() as cur:
            cur.execute("SELECT LOG_MODE FROM V$DATABASE")
            row = cur.fetchone()
            if row is None or row[0] != "ARCHIVELOG":
                raise PrerequisiteError(
                    "Database is not in ARCHIVELOG mode. "
                    "Run: ALTER DATABASE ARCHIVELOG"
                )
        logger.info("ARCHIVELOG mode: OK")

    def check_supplemental_logging(self) -> None:
        """최소(minimal) supplemental logging이 활성화되었는지 확인합니다.

        V$DATABASE.SUPPLEMENTAL_LOG_DATA_MIN이 'YES' 또는 'IMPLICIT'인지 검증합니다.

        Supplemental logging은 LogMiner SQL_REDO에 변경 전 값(before image)을
        포함시키는 Oracle 기능입니다. 최소 수준에서는 유니크 인덱스 컬럼이 포함되며,
        추가로 테이블별 PK supplemental logging을 설정하면 더 안정적입니다.

        Raises:
            PrerequisiteError: Supplemental logging이 비활성화된 경우.
                해결: ALTER DATABASE ADD SUPPLEMENTAL LOG DATA
        """
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT SUPPLEMENTAL_LOG_DATA_MIN FROM V$DATABASE"
            )
            row = cur.fetchone()
            if row is None or row[0] not in ("YES", "IMPLICIT"):
                raise PrerequisiteError(
                    "Minimal supplemental logging is not enabled. "
                    "Run: ALTER DATABASE ADD SUPPLEMENTAL LOG DATA"
                )
        logger.info("Supplemental logging: OK")

    def check_logminer_privileges(self) -> None:
        """현재 세션에 LogMiner 필수 권한/역할이 있는지 확인합니다.

        필수 시스템 권한:
            - SELECT ANY TRANSACTION: V$LOGMNR_CONTENTS 조회에 필요.
            - LOGMINING: DBMS_LOGMNR 패키지 실행에 필요 (Oracle 12c+).

        필수 역할:
            - SELECT_CATALOG_ROLE: V$LOG, V$LOGFILE 등 데이터 딕셔너리 뷰 접근에 필요.

        SESSION_PRIVS와 SESSION_ROLES 뷰를 조회하여 현재 세션에
        실제로 부여된 권한/역할을 확인합니다.

        Raises:
            PrerequisiteError: 필수 권한 또는 역할이 누락된 경우.
        """
        required_privs = {
            "SELECT ANY TRANSACTION",
            "LOGMINING",
        }
        required_roles = {
            "SELECT_CATALOG_ROLE",
        }

        with self._conn.cursor() as cur:
            # 현재 세션의 시스템 권한 조회
            cur.execute("SELECT PRIVILEGE FROM SESSION_PRIVS")
            granted_privs = {row[0] for row in cur.fetchall()}

            missing_privs = required_privs - granted_privs
            if missing_privs:
                raise PrerequisiteError(
                    f"Missing privileges: {', '.join(sorted(missing_privs))}"
                )

            # 현재 세션의 역할 조회
            cur.execute("SELECT ROLE FROM SESSION_ROLES")
            granted_roles = {row[0] for row in cur.fetchall()}

            missing_roles = required_roles - granted_roles
            if missing_roles:
                raise PrerequisiteError(
                    f"Missing roles: {', '.join(sorted(missing_roles))}"
                )

        logger.info("LogMiner privileges: OK")

    def check_table_access(self, owners: list[str]) -> None:
        """LogMiner 관련 V$ 뷰에 SELECT 권한이 있는지 확인합니다.

        CDC 동작에 필수적인 4개의 V$ 뷰에 대해 실제 SELECT를 시도하여
        접근 가능 여부를 확인합니다:
            - V$LOGMNR_CONTENTS: LogMiner 결과 조회 (핵심 뷰)
            - V$LOG: 온라인 redo log 그룹 정보 조회
            - V$LOGFILE: 온라인 redo log 파일 경로 조회
            - V$ARCHIVED_LOG: 아카이브 로그 파일 정보 조회

        Args:
            owners: 대상 테이블 소유자 목록 (현재는 V$ 뷰 검증에만 사용).

        Raises:
            PrerequisiteError: V$ 뷰에 접근할 수 없는 경우.
                해결: GRANT SELECT ON V_$뷰이름 TO cdc_user
        """
        with self._conn.cursor() as cur:
            for view in ("V$LOGMNR_CONTENTS", "V$LOG", "V$LOGFILE", "V$ARCHIVED_LOG"):
                try:
                    cur.execute(f"SELECT 1 FROM {view} WHERE ROWNUM = 1")
                except Exception:
                    raise PrerequisiteError(
                        f"Cannot access {view}. Grant SELECT on {view} to the CDC user."
                    )

        logger.info("Table/view access: OK")
