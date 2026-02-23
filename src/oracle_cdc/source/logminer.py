"""Oracle LogMiner 세션 관리: 로그 파일 등록, 세션 시작/종료, 변경 조회.

이 모듈은 Oracle DBMS_LOGMNR 패키지를 래핑하여 LogMiner 세션의 전체 라이프사이클을
관리합니다.

LogMiner 세션 라이프사이클:
    1. ADD_LOGFILE: 분석 대상 redo 로그 파일을 등록합니다.
       첫 번째 파일은 옵션 1(NEW)로, 이후 파일은 2(ADDFILE)로 추가합니다.
    2. START_LOGMNR: SCN 범위와 옵션을 지정하여 분석 세션을 시작합니다.
       시작 후 V$LOGMNR_CONTENTS 뷰를 통해 변경 내역을 조회할 수 있습니다.
    3. V$LOGMNR_CONTENTS 조회: DML 변경(INSERT/UPDATE/DELETE)을 읽습니다.
       각 행에는 SQL_REDO(재실행 SQL), SCN, 테이블 정보, CSF 플래그 등이 포함됩니다.
    4. END_LOGMNR: 세션을 종료하고 리소스를 해제합니다.

V$LOGMNR_CONTENTS 주요 컬럼:
    - SCN: System Change Number (변경 순서 번호)
    - OPERATION_CODE: 1=INSERT, 2=DELETE, 3=UPDATE
    - SEG_OWNER: 테이블 소유자(스키마)
    - TABLE_NAME: 테이블 이름
    - SQL_REDO: LogMiner가 재구성한 DML SQL 문자열
    - XID: 트랜잭션 ID (같은 TX의 변경은 동일한 XID)
    - RS_ID: Redo Record Set ID (CSF 조립 키)
    - SSN: SQL Sequence Number (CSF 조립 키)
    - CSF: Continuation SQL Flag (1=SQL_REDO가 다음 행에 계속됨, 0=완료)
    - ROW_ID: 변경된 행의 ROWID

COMMITTED_DATA_ONLY 옵션의 의미:
    이 옵션을 사용하면 V$LOGMNR_CONTENTS에 커밋된 트랜잭션의 변경만 나타납니다.
    롤백된 트랜잭션이 자동 제외되므로, CDC 프로그램이 별도의 트랜잭션 버퍼링을
    구현할 필요가 없습니다. AWS DMS LogMiner 모드의 기본 동작이기도 합니다.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Iterator

from oracle_cdc.config import LogMinerOptions, TableMapping
from oracle_cdc.errors import LogMinerError
from oracle_cdc.source.log_file_manager import LogFile

if TYPE_CHECKING:
    import oracledb

logger = logging.getLogger(__name__)

# V$LOGMNR_CONTENTS SELECT 결과의 컬럼 인덱스 상수.
# 쿼리의 SELECT 절 순서와 일치해야 합니다.
_COL_SCN = 0              # SCN (System Change Number)
_COL_OPERATION_CODE = 1   # OPERATION_CODE (1=INSERT, 2=DELETE, 3=UPDATE)
_COL_SEG_OWNER = 2        # SEG_OWNER (테이블 소유자/스키마)
_COL_TABLE_NAME = 3       # TABLE_NAME (테이블 이름)
_COL_SQL_REDO = 4         # SQL_REDO (재구성된 DML SQL 문자열)
_COL_TIMESTAMP = 5        # TIMESTAMP (변경 발생 시각)
_COL_XID = 6              # XID (트랜잭션 ID, RAW 타입)
_COL_RS_ID = 7            # RS_ID (Redo Record Set ID, CSF 조립 키)
_COL_SSN = 8              # SSN (SQL Sequence Number, CSF 조립 키)
_COL_CSF = 9              # CSF (Continuation SQL Flag: 1=계속, 0=완료)
_COL_ROW_ID = 10          # ROW_ID (변경된 행의 ROWID)


class LogMinerSession:
    """Oracle LogMiner 세션의 전체 라이프사이클을 관리합니다.

    단일 세션 내에서 로그 파일 등록 → 세션 시작 → 변경 조회 → 세션 종료의
    순서를 보장합니다.

    사용 패턴:
        session = LogMinerSession(conn, options)
        session.add_log_files(log_files)      # 1. 로그 파일 등록
        session.start(start_scn, end_scn)      # 2. 세션 시작
        for row in session.query_changes(tables):  # 3. 변경 조회
            process(row)
        session.end()                          # 4. 세션 종료

    Attributes:
        _conn: Oracle 연결 객체.
        _options: LogMiner START_LOGMNR 옵션 설정.
        _started: 세션이 시작된 상태인지 추적하는 플래그.
    """

    # V$LOGMNR_CONTENTS OPERATION_CODE 상수
    OP_INSERT = 1   # INSERT 연산
    OP_DELETE = 2   # DELETE 연산
    OP_UPDATE = 3   # UPDATE 연산

    def __init__(self, conn: oracledb.Connection, options: LogMinerOptions):
        self._conn = conn
        self._options = options
        self._started = False

    def add_log_files(self, log_files: list[LogFile]) -> None:
        """DBMS_LOGMNR.ADD_LOGFILE로 분석 대상 로그 파일을 등록합니다.

        LogMiner 세션을 시작하기 전에, 분석할 redo 로그 파일을 등록해야 합니다.
        첫 번째 파일은 옵션 1(DBMS_LOGMNR.NEW = 새 세션용)로 등록하고,
        이후 파일은 옵션 2(DBMS_LOGMNR.ADDFILE = 기존 목록에 추가)로 등록합니다.

        파일은 LogFileManager.find_log_files()가 반환한 순서대로 등록됩니다.

        Args:
            log_files: 등록할 LogFile 목록 (비어 있으면 안 됨).

        Raises:
            LogMinerError: 빈 리스트가 전달된 경우.
            oracledb.Error: ADD_LOGFILE 프로시저 실행 실패 시 (파일 미존재 등).
        """
        if not log_files:
            raise LogMinerError("No log files to add to LogMiner session")

        with self._conn.cursor() as cur:
            for i, lf in enumerate(log_files):
                # 첫 파일: DBMS_LOGMNR.NEW(1) = 이전 목록 초기화 후 새로 시작
                # 이후 파일: DBMS_LOGMNR.ADDFILE(2) = 기존 목록에 추가
                option = 1 if i == 0 else 2
                cur.callproc(
                    "DBMS_LOGMNR.ADD_LOGFILE",
                    [lf.name, option],
                )
                logger.debug(
                    "Added log file: %s (seq=%d, scn=%d-%d, archived=%s)",
                    lf.name,
                    lf.sequence,
                    lf.first_change,
                    lf.next_change,
                    lf.is_archived,
                )

        logger.info("Added %d log files to LogMiner", len(log_files))

    def start(self, start_scn: int, end_scn: int) -> None:
        """LogMiner 분석 세션을 시작합니다.

        DBMS_LOGMNR.START_LOGMNR 프로시저를 호출하여, 등록된 로그 파일에서
        지정한 SCN 범위 내의 변경을 분석할 준비를 합니다.

        시작 후 V$LOGMNR_CONTENTS 뷰를 통해 변경을 조회할 수 있습니다.

        OPTIONS 비트마스크 구성:
            - DICT_FROM_ONLINE_CATALOG (64): 현재 DB의 데이터 딕셔너리를 사용.
              별도의 딕셔너리 파일(DBMS_LOGMNR_D.BUILD) 생성이 불필요합니다.
              단, DDL이 발생하면 딕셔너리가 변경 시점과 다를 수 있습니다.
            - COMMITTED_DATA_ONLY (256): 커밋된 트랜잭션의 변경만 반환.
              롤백된 트랜잭션은 자동 필터링되어 별도 트랜잭션 버퍼링이 불필요합니다.
            - NO_ROWID_IN_STMT (65536): SQL_REDO에서 ROWID 조건 제외.
              PostgreSQL에는 ROWID가 없으므로, WHERE ROWID = '...' 조건을 제거합니다.

        Args:
            start_scn: 분석 시작 SCN (이 SCN 이상의 변경을 읽음).
            end_scn: 분석 종료 SCN (이 SCN 미만까지 읽음).

        Raises:
            LogMinerError: START_LOGMNR 실행 실패 시.
        """
        # 설정된 옵션에 따라 비트마스크 조합
        options_val = 0
        if self._options.dict_from_online_catalog:
            options_val |= 64      # DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG
        if self._options.committed_data_only:
            options_val |= 256     # DBMS_LOGMNR.COMMITTED_DATA_ONLY
        if self._options.no_rowid_in_stmt:
            options_val |= 65536   # DBMS_LOGMNR.NO_ROWID_IN_STMT

        sql = """
            BEGIN
                DBMS_LOGMNR.START_LOGMNR(
                    STARTSCN => :start_scn,
                    ENDSCN   => :end_scn,
                    OPTIONS  => :options
                );
            END;
        """
        try:
            with self._conn.cursor() as cur:
                cur.execute(
                    sql,
                    {
                        "start_scn": start_scn,
                        "end_scn": end_scn,
                        "options": options_val,
                    },
                )
            self._started = True
            logger.info(
                "LogMiner session started (SCN %d to %d, options=%d)",
                start_scn,
                end_scn,
                options_val,
            )
        except Exception as e:
            raise LogMinerError(f"Failed to start LogMiner: {e}") from e

    def query_changes(
        self, tables: list[TableMapping]
    ) -> Iterator[dict]:
        """V$LOGMNR_CONTENTS에서 대상 테이블의 DML 변경을 조회합니다.

        설정된 테이블 목록에 대해서만 INSERT(1), DELETE(2), UPDATE(3) 연산을
        필터링하여 조회합니다. 결과는 SCN → RS_ID → SSN 순으로 정렬되어,
        CSF 조립기(CSFAssembler)가 순서대로 처리할 수 있습니다.

        XID 컬럼 처리:
            Oracle에서 XID는 RAW(8) 타입으로 반환됩니다.
            bytes인 경우 hex() 문자열로 변환하여 일관된 문자열 형식으로 제공합니다.

        CSF 컬럼 처리:
            CSF=1이면 SQL_REDO가 다음 행에 계속됩니다.
            CSF=0이면 해당 행에서 SQL_REDO가 완료됩니다.
            CSFAssembler가 이 플래그를 보고 다중 행을 결합합니다.

        arraysize=1000 설정:
            한 번의 fetch 라운드트립에 1000행씩 가져와 네트워크 왕복을 줄입니다.

        Args:
            tables: 조회 대상 테이블 매핑 목록.

        Yields:
            각 변경 행의 딕셔너리. 키:
                scn, operation_code, seg_owner, table_name, sql_redo,
                timestamp, xid, rs_id, ssn, csf, row_id

        Raises:
            LogMinerError: 세션이 시작되지 않은 상태에서 호출한 경우.
        """
        if not self._started:
            raise LogMinerError("LogMiner session not started")

        # 대상 테이블 필터 조건 생성 (SEG_OWNER, TABLE_NAME 쌍)
        table_conditions = " OR ".join(
            f"(SEG_OWNER = '{t.owner}' AND TABLE_NAME = '{t.table}')"
            for t in tables
        )

        sql = f"""
            SELECT
                SCN,
                OPERATION_CODE,
                SEG_OWNER,
                TABLE_NAME,
                SQL_REDO,
                TIMESTAMP,
                XID,
                RS_ID,
                SSN,
                CSF,
                ROW_ID
            FROM V$LOGMNR_CONTENTS
            WHERE OPERATION_CODE IN (1, 2, 3)
              AND ({table_conditions})
            ORDER BY SCN, RS_ID, SSN
        """

        with self._conn.cursor() as cur:
            cur.arraysize = 1000  # 네트워크 왕복 최소화를 위한 fetch 크기
            cur.execute(sql)
            for row in cur:
                yield {
                    "scn": int(row[_COL_SCN]),
                    "operation_code": int(row[_COL_OPERATION_CODE]),
                    "seg_owner": row[_COL_SEG_OWNER],
                    "table_name": row[_COL_TABLE_NAME],
                    "sql_redo": row[_COL_SQL_REDO],
                    "timestamp": str(row[_COL_TIMESTAMP]) if row[_COL_TIMESTAMP] else None,
                    # XID: Oracle RAW 타입은 bytes로 반환되므로 hex 문자열로 변환
                    "xid": row[_COL_XID].hex() if isinstance(row[_COL_XID], bytes) else str(row[_COL_XID]) if row[_COL_XID] else None,
                    "rs_id": row[_COL_RS_ID],
                    "ssn": int(row[_COL_SSN]) if row[_COL_SSN] is not None else None,
                    "csf": int(row[_COL_CSF]) if row[_COL_CSF] is not None else 0,
                    "row_id": row[_COL_ROW_ID],
                }

    def end(self) -> None:
        """LogMiner 세션을 종료하고 관련 리소스를 해제합니다.

        DBMS_LOGMNR.END_LOGMNR을 호출합니다.
        세션 종료 후에는 V$LOGMNR_CONTENTS 조회가 불가능합니다.

        종료 실패 시 예외를 전파하지 않고 경고 로그만 남깁니다.
        이는 이미 세션이 비정상 종료된 경우(Oracle 재시작 등)에도
        CDC 프로세스가 안전하게 진행될 수 있도록 하기 위함입니다.
        """
        if not self._started:
            return
        try:
            with self._conn.cursor() as cur:
                cur.execute("BEGIN DBMS_LOGMNR.END_LOGMNR; END;")
            self._started = False
            logger.debug("LogMiner session ended")
        except Exception as e:
            self._started = False
            logger.warning("Error ending LogMiner session: %s", e)
