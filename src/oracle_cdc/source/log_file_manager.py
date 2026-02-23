"""Oracle 19c+ 로그 파일 탐색 매니저 (CONTINUOUS_MINE 대체).

배경:
    Oracle 12.1까지는 DBMS_LOGMNR.START_LOGMNR에 CONTINUOUS_MINE 옵션을 주면
    LogMiner가 자동으로 필요한 redo log 파일을 탐색했습니다.
    그러나 Oracle 19c에서 이 옵션이 완전히 제거되었으므로,
    CDC 프로그램이 직접 로그 파일을 탐색하여 ADD_LOGFILE로 등록해야 합니다.

    이 모듈은 V$ARCHIVED_LOG와 V$LOG/V$LOGFILE 뷰를 조회하여
    주어진 SCN 범위에 해당하는 로그 파일 목록을 구성합니다.

Oracle Redo Log 구조:
    - Online Redo Log: 순환(circular) 방식으로 사용되는 현재 활성 로그 파일.
      V$LOG(그룹 정보) + V$LOGFILE(물리적 파일 경로)로 조회합니다.
    - Archived Redo Log: ARCHIVELOG 모드에서 로그 스위치 시 아카이브된 파일.
      V$ARCHIVED_LOG에서 조회합니다.

SCN 범위 매칭 로직:
    각 로그 파일은 [FIRST_CHANGE#, NEXT_CHANGE#) 범위의 SCN을 포함합니다.
    요청 범위 [start_scn, end_scn)과 로그 범위가 겹치는지 판단:
        file.first_change < end_scn AND file.next_change > start_scn

사용 흐름:
    lfm = LogFileManager(conn)
    current_scn = lfm.get_current_scn()
    log_files = lfm.find_log_files(last_checkpoint_scn, current_scn)
    # log_files를 LogMinerSession.add_log_files()에 전달
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from oracle_cdc.errors import LogMinerError

if TYPE_CHECKING:
    import oracledb

logger = logging.getLogger(__name__)


@dataclass
class LogFile:
    """Oracle redo 로그 파일 정보.

    LogMinerSession.add_log_files()에 전달되어
    DBMS_LOGMNR.ADD_LOGFILE 프로시저의 인자로 사용됩니다.

    Attributes:
        name: 로그 파일의 전체 경로 (예: "/u01/app/oracle/archivelog/arc_0001.log").
        first_change: 이 로그 파일에 기록된 첫 번째 SCN (FIRST_CHANGE#).
        next_change: 다음 로그 파일의 첫 번째 SCN (NEXT_CHANGE#).
                     이 값 미만까지가 현재 파일의 SCN 범위입니다.
        sequence: 로그 시퀀스 번호. 로그 스위치마다 1씩 증가하는 고유 순서 번호입니다.
        is_archived: True이면 아카이브 로그, False이면 온라인 redo 로그.
    """

    name: str
    first_change: int
    next_change: int
    sequence: int
    is_archived: bool


class LogFileManager:
    """SCN 범위에 해당하는 Oracle redo 로그 파일을 탐색합니다.

    Oracle 19c에서 제거된 CONTINUOUS_MINE 옵션을 대체하여,
    V$ARCHIVED_LOG(아카이브 로그)와 V$LOG+V$LOGFILE(온라인 로그)를
    직접 조회하여 필요한 로그 파일 목록을 구성합니다.

    CDC 파이프라인에서의 위치:
        app._poll_once() → LogFileManager.find_log_files() → LogMinerSession.add_log_files()

    Attributes:
        _conn: Oracle 연결 객체.
    """

    def __init__(self, conn: oracledb.Connection):
        self._conn = conn

    def get_current_scn(self) -> int:
        """현재 데이터베이스의 SCN(System Change Number)을 조회합니다.

        V$DATABASE.CURRENT_SCN은 데이터베이스의 현재 글로벌 SCN으로,
        새로운 트랜잭션이 커밋될 때마다 단조 증가합니다.

        CDC 폴링 루프에서 이 값을 end_scn으로 사용하여,
        마지막 체크포인트 이후의 변경 범위를 결정합니다.

        Returns:
            현재 데이터베이스 SCN (정수).

        Raises:
            LogMinerError: V$DATABASE 조회 실패 시.
        """
        with self._conn.cursor() as cur:
            cur.execute("SELECT CURRENT_SCN FROM V$DATABASE")
            row = cur.fetchone()
            if row is None:
                raise LogMinerError("Failed to get current SCN from V$DATABASE")
            return int(row[0])

    def get_min_scn(self) -> int:
        """사용 가능한 로그 파일의 최소 SCN을 조회합니다.

        아카이브 로그와 온라인 로그 전체에서 가장 오래된 FIRST_CHANGE#를 반환합니다.
        이 값보다 오래된 SCN으로 CDC를 시작할 수 없습니다.

        Returns:
            사용 가능한 최소 SCN.

        Raises:
            LogMinerError: 사용 가능한 로그 파일이 전혀 없는 경우.
        """
        with self._conn.cursor() as cur:
            # 아카이브 로그에서 최소 SCN 조회
            # DELETED='NO': 아직 삭제되지 않은 파일만
            # STANDBY_DEST='NO': standby DB 전용 복사본 제외
            cur.execute(
                "SELECT MIN(FIRST_CHANGE#) FROM V$ARCHIVED_LOG "
                "WHERE DELETED = 'NO' AND STANDBY_DEST = 'NO'"
            )
            archived_min = cur.fetchone()

            # 온라인 redo 로그에서 최소 SCN 조회
            cur.execute("SELECT MIN(FIRST_CHANGE#) FROM V$LOG")
            online_min = cur.fetchone()

            candidates = []
            if archived_min and archived_min[0] is not None:
                candidates.append(int(archived_min[0]))
            if online_min and online_min[0] is not None:
                candidates.append(int(online_min[0]))

            if not candidates:
                raise LogMinerError("No log files available")
            return min(candidates)

    def find_log_files(self, start_scn: int, end_scn: int) -> list[LogFile]:
        """주어진 SCN 범위 [start_scn, end_scn)에 해당하는 로그 파일을 탐색합니다.

        아카이브 로그와 온라인 로그를 모두 조회하고, 중복을 제거한 뒤
        first_change 오름차순으로 정렬하여 반환합니다.

        파일이 범위에 포함되는 조건:
            file.first_change < end_scn AND file.next_change > start_scn
        즉, 파일의 SCN 범위가 요청 범위와 한 부분이라도 겹치면 포함됩니다.

        Args:
            start_scn: 탐색 시작 SCN (포함).
            end_scn: 탐색 종료 SCN (미포함).

        Returns:
            LogFile 리스트 (first_change 오름차순 정렬, 빈 리스트 가능).
        """
        logs: list[LogFile] = []

        # 1. 아카이브 로그 조회 (V$ARCHIVED_LOG)
        logs.extend(self._find_archived_logs(start_scn, end_scn))

        # 2. 온라인 redo 로그 조회 (V$LOG + V$LOGFILE)
        logs.extend(self._find_online_logs(start_scn, end_scn))

        # 파일명 기준 중복 제거 (아카이브와 온라인이 동일 파일을 가리킬 수 있음)
        seen = set()
        unique_logs = []
        for log in logs:
            if log.name not in seen:
                seen.add(log.name)
                unique_logs.append(log)

        # first_change 오름차순 정렬 (LogMiner ADD_LOGFILE 순서 결정)
        unique_logs.sort(key=lambda x: x.first_change)

        if not unique_logs:
            logger.debug(
                "No log files found for SCN range [%d, %d)", start_scn, end_scn
            )
        else:
            logger.debug(
                "Found %d log files for SCN range [%d, %d)",
                len(unique_logs),
                start_scn,
                end_scn,
            )

        return unique_logs

    def _find_archived_logs(self, start_scn: int, end_scn: int) -> list[LogFile]:
        """V$ARCHIVED_LOG에서 아카이브 redo 로그를 조회합니다.

        필터 조건:
            - DELETED = 'NO': RMAN이나 수동으로 삭제되지 않은 파일만 대상.
            - STANDBY_DEST = 'NO': standby DB용 복사본 제외.
            - NAME IS NOT NULL: 파일 경로가 기록된 것만 (간혹 NULL인 행이 존재).
            - SCN 범위 중첩 조건: FIRST_CHANGE# < end_scn AND NEXT_CHANGE# > start_scn.

        Args:
            start_scn: 시작 SCN.
            end_scn: 종료 SCN.

        Returns:
            매칭되는 아카이브 로그 파일 목록.
        """
        sql = """
            SELECT NAME, FIRST_CHANGE#, NEXT_CHANGE#, SEQUENCE#
            FROM V$ARCHIVED_LOG
            WHERE DELETED = 'NO'
              AND STANDBY_DEST = 'NO'
              AND NAME IS NOT NULL
              AND FIRST_CHANGE# < :end_scn
              AND NEXT_CHANGE# > :start_scn
            ORDER BY FIRST_CHANGE#
        """
        logs = []
        with self._conn.cursor() as cur:
            cur.execute(sql, {"start_scn": start_scn, "end_scn": end_scn})
            for row in cur:
                logs.append(
                    LogFile(
                        name=row[0],
                        first_change=int(row[1]),
                        next_change=int(row[2]),
                        sequence=int(row[3]),
                        is_archived=True,
                    )
                )
        return logs

    def _find_online_logs(self, start_scn: int, end_scn: int) -> list[LogFile]:
        """V$LOG + V$LOGFILE에서 온라인 redo 로그를 조회합니다.

        V$LOG: 로그 그룹 정보 (상태, SCN 범위, 시퀀스).
        V$LOGFILE: 로그 그룹의 물리적 파일 경로 (MEMBER).
        두 뷰를 GROUP#으로 조인합니다.

        필터 조건:
            - L.FIRST_CHANGE# < end_scn: 로그가 요청 범위 이전에 시작된 것.
            - L.NEXT_CHANGE# > start_scn OR L.STATUS = 'CURRENT':
              로그가 요청 범위 이후까지 이어지거나, 현재 기록 중인 로그.
              STATUS='CURRENT'인 로그는 NEXT_CHANGE#가 무한대에 해당하므로 별도 처리.
            - LF.STATUS IS NULL: 정상 상태의 멤버 파일만 (INVALID, STALE 제외).

        CURRENT 로그의 특수 처리:
            현재 기록 중인 로그는 NEXT_CHANGE#가 확정되지 않았으므로(극히 큰 값 또는 None),
            end_scn + 1로 치환하여 항상 범위에 포함되도록 합니다.

        Args:
            start_scn: 시작 SCN.
            end_scn: 종료 SCN.

        Returns:
            매칭되는 온라인 로그 파일 목록.
        """
        sql = """
            SELECT LF.MEMBER, L.FIRST_CHANGE#, L.NEXT_CHANGE#, L.SEQUENCE#
            FROM V$LOG L
            JOIN V$LOGFILE LF ON L.GROUP# = LF.GROUP#
            WHERE L.FIRST_CHANGE# < :end_scn
              AND (L.NEXT_CHANGE# > :start_scn OR L.STATUS = 'CURRENT')
              AND LF.STATUS IS NULL
            ORDER BY L.FIRST_CHANGE#
        """
        logs = []
        with self._conn.cursor() as cur:
            cur.execute(sql, {"start_scn": start_scn, "end_scn": end_scn})
            for row in cur:
                # CURRENT 로그의 NEXT_CHANGE#는 미확정이므로 end_scn+1로 대체
                next_change = int(row[2]) if row[2] is not None else end_scn + 1
                logs.append(
                    LogFile(
                        name=row[0],
                        first_change=int(row[1]),
                        next_change=next_change,
                        sequence=int(row[3]),
                        is_archived=False,
                    )
                )
        return logs
