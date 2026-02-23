"""CDC 파이프라인 예외 계층 및 재시도 데코레이터.

이 모듈은 CDC 파이프라인 전체에서 사용되는 예외 클래스의 계층 구조를 정의합니다.
모든 CDC 관련 예외는 CDCError를 상속하여, 호출 측에서 CDC 고유 오류를
일괄적으로 처리할 수 있도록 합니다.

예외 계층 구조:
    CDCError (기본 예외)
    ├── ConfigError          - YAML 설정 파일 검증 실패
    ├── OracleConnectionError - Oracle 연결/풀 오류
    ├── LogMinerError        - LogMiner 세션 시작/종료/쿼리 오류
    ├── ParseError           - SQL_REDO 문자열 파싱 실패
    ├── PostgreSQLError      - PostgreSQL 쓰기/연결 오류
    ├── CheckpointError      - 체크포인트 저장/로드 실패
    └── PrerequisiteError    - Oracle 사전 조건 미충족

retry_with_backoff 데코레이터는 지수 백오프(exponential backoff) 전략으로
일시적 장애를 자동 재시도하며, Oracle/PostgreSQL 연결 복구에 사용됩니다.
"""

import functools
import logging
import time

logger = logging.getLogger(__name__)


class CDCError(Exception):
    """CDC 파이프라인의 기본 예외 클래스.

    모든 CDC 관련 예외가 이 클래스를 상속합니다.
    호출 측에서 except CDCError로 CDC 관련 오류를 일괄 처리할 수 있습니다.
    """


class ConfigError(CDCError):
    """설정(Configuration) 관련 오류.

    YAML 파일 파싱 실패, 필수 설정값 누락, Pydantic 검증 실패 등
    설정 로딩 과정에서 발생하는 모든 오류를 포함합니다.
    """


class OracleConnectionError(CDCError):
    """Oracle 데이터베이스 연결 오류.

    커넥션 풀 생성 실패, 커넥션 획득 실패, 네트워크 연결 끊김 등
    Oracle과의 통신 과정에서 발생하는 오류를 포함합니다.
    retry_with_backoff 데코레이터와 함께 사용하여 자동 재연결을 지원합니다.
    """


class LogMinerError(CDCError):
    """Oracle LogMiner 세션 관련 오류.

    DBMS_LOGMNR.ADD_LOGFILE 실패, START_LOGMNR 실패,
    V$LOGMNR_CONTENTS 쿼리 오류, 로그 파일 탐색 실패 등
    LogMiner 운영 전반의 오류를 포함합니다.
    """


class ParseError(CDCError):
    """SQL_REDO 파싱 오류.

    LogMiner가 생성한 SQL_REDO 문자열을 파싱하는 과정에서 발생하는 오류입니다.
    지원하지 않는 SQL 형식, 컬럼/값 개수 불일치, TO_DATE 날짜 포맷 변환 실패 등을
    포함합니다.
    """


class PostgreSQLError(CDCError):
    """PostgreSQL 타겟 데이터베이스 관련 오류.

    커넥션 풀 생성 실패, DML 적용 실패 (INSERT/UPDATE/DELETE),
    트랜잭션 커밋 오류, 제약조건 위반 등 PostgreSQL 쓰기 경로의
    모든 오류를 포함합니다.
    """


class CheckpointError(CDCError):
    """체크포인트 저장/로드 오류.

    JSON 파일 쓰기/읽기 실패, 체크포인트 테이블 접근 실패,
    손상된 체크포인트 데이터 발견 등 체크포인트 관련 오류를 포함합니다.
    """


class PrerequisiteError(CDCError):
    """Oracle 사전 조건 미충족 오류.

    ARCHIVELOG 모드 비활성화, supplemental logging 미설정,
    필수 권한(LOGMINING, SELECT ANY TRANSACTION 등) 미부여,
    V$ 뷰 접근 불가 등 CDC 실행에 필요한 Oracle 사전 조건이
    충족되지 않을 때 발생합니다.
    """


def retry_with_backoff(
    max_retries: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    retryable_exceptions: tuple[type[Exception], ...] = (CDCError,),
):
    """지수 백오프(Exponential Backoff) 방식의 재시도 데코레이터.

    일시적 장애(네트워크 끊김, DB 재시작 등)를 자동으로 재시도합니다.
    재시도 간 대기 시간은 base_delay * 2^attempt로 기하급수적으로 증가하며,
    max_delay를 초과하지 않습니다.

    대기 시간 예시 (base_delay=2.0, max_delay=60.0):
        1차 재시도: 2초 대기
        2차 재시도: 4초 대기
        3차 재시도: 8초 대기
        4차 재시도: 16초 대기
        5차 재시도: 32초 대기

    Args:
        max_retries: 최대 재시도 횟수. 초기 시도를 제외한 추가 시도 횟수입니다.
                     예: max_retries=3이면 총 4번(초기 1 + 재시도 3) 시도합니다.
        base_delay: 첫 번째 재시도 전 대기 시간(초). 이후 시도마다 2배씩 증가합니다.
        max_delay: 최대 대기 시간 상한(초). 계산된 대기 시간이 이 값을 초과하면
                   max_delay로 제한됩니다.
        retryable_exceptions: 재시도를 트리거할 예외 타입의 튜플.
                              여기 포함되지 않은 예외는 즉시 상위로 전파됩니다.

    Returns:
        데코레이터 함수.

    사용 예:
        @retry_with_backoff(max_retries=5, base_delay=2.0,
                            retryable_exceptions=(OracleConnectionError,))
        def connect():
            ...
    """

    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_exception = None
            # attempt=0은 최초 시도, 1~max_retries는 재시도
            for attempt in range(max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except retryable_exceptions as e:
                    last_exception = e
                    if attempt == max_retries:
                        # 모든 재시도 소진 - 마지막 예외를 그대로 raise
                        logger.error(
                            "All %d retries exhausted for %s: %s",
                            max_retries,
                            func.__name__,
                            e,
                        )
                        raise
                    # 지수 백오프 대기 시간 계산: base_delay * 2^attempt, 상한 max_delay
                    delay = min(base_delay * (2 ** attempt), max_delay)
                    logger.warning(
                        "Attempt %d/%d for %s failed: %s. Retrying in %.1fs",
                        attempt + 1,
                        max_retries,
                        func.__name__,
                        e,
                        delay,
                    )
                    time.sleep(delay)
            raise last_exception  # 도달 불가하지만 타입 체커를 위해 유지

        return wrapper

    return decorator
