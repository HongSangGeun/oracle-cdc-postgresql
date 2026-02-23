"""Pydantic 기반 설정 모델 및 YAML 로딩 + 환경변수 치환.

이 모듈은 CDC 프로그램의 전체 설정을 Pydantic v2 모델로 정의하고,
YAML 파일에서 설정을 로드하는 기능을 제공합니다.

핵심 기능:
    1. YAML 파일 로딩 (PyYAML safe_load)
    2. 환경변수 치환: ${ENV_VAR:default} 문법 지원
       - ${ORACLE_PASSWORD:} → 환경변수 ORACLE_PASSWORD 값, 없으면 빈 문자열
       - ${ORACLE_HOST:localhost} → 환경변수 값 또는 기본값 "localhost"
    3. Pydantic v2 model_validate로 타입 검증 및 기본값 적용

설정 모델 계층:
    AppConfig (최상위)
    ├── OracleConfig      - Oracle 소스 DB 접속 정보
    ├── PostgreSQLConfig  - PostgreSQL 타겟 DB 접속 정보
    ├── TableMapping[]    - 소스→타겟 테이블 매핑 목록
    ├── CDCSettings       - CDC 동작 파라미터
    │   └── LogMinerOptions - LogMiner START_LOGMNR 옵션 플래그
    ├── CheckpointConfig  - 체크포인트 저장 방식 설정
    └── LoggingConfig     - 로깅 레벨/포맷 설정

사용 예:
    config = load_config("config/cdc_config.yaml")
    print(config.oracle.dsn)  # "localhost:1521/ORCLPDB1"
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field


def _substitute_env_vars(value: str) -> str:
    """문자열 내 ${ENV_VAR:default} 패턴을 환경변수 값으로 치환합니다.

    정규식 패턴: ${변수명} 또는 ${변수명:기본값}
      - 변수명: [A-Za-z_]로 시작, [A-Za-z0-9_]로 구성
      - 기본값: 콜론(:) 뒤의 문자열, 생략 시 빈 문자열

    Args:
        value: 환경변수 참조가 포함될 수 있는 문자열.

    Returns:
        환경변수가 치환된 문자열.

    예시:
        os.environ["DB_HOST"] = "10.0.0.1"
        _substitute_env_vars("${DB_HOST:localhost}")  → "10.0.0.1"
        _substitute_env_vars("${MISSING:fallback}")   → "fallback"
        _substitute_env_vars("${MISSING}")            → ""
    """

    def _replace(match: re.Match) -> str:
        var_name = match.group(1)       # 환경변수 이름
        default = match.group(3)        # 콜론 뒤 기본값 (없으면 None)
        return os.environ.get(var_name, default if default is not None else "")

    return re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(:([^}]*))?\}", _replace, value)


def _walk_and_substitute(obj):
    """중첩된 dict/list 구조를 재귀 탐색하며 모든 문자열 값의 환경변수를 치환합니다.

    YAML 파싱 결과 (dict/list/str/int/float/bool 조합)를 입력받아,
    문자열 값에 대해서만 _substitute_env_vars를 적용합니다.
    숫자, 불리언 등 비문자열 값은 변경 없이 그대로 반환합니다.

    Args:
        obj: YAML 파싱 결과 객체 (dict, list, str, int, float, bool, None 등).

    Returns:
        환경변수가 치환된 동일 구조의 객체.
    """
    if isinstance(obj, dict):
        return {k: _walk_and_substitute(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_walk_and_substitute(item) for item in obj]
    if isinstance(obj, str):
        return _substitute_env_vars(obj)
    return obj


class OracleConfig(BaseModel):
    """Oracle 소스 데이터베이스 접속 설정.

    python-oracledb 라이브러리의 create_pool()에 전달되는 파라미터를 정의합니다.
    Thin 모드(Oracle Client 불필요)로 동작합니다.

    Attributes:
        host: Oracle 호스트 주소 (IP 또는 호스트명).
        port: Oracle 리스너 포트 (기본 1521).
        service_name: Oracle 서비스 이름 (예: ORCLPDB1). SID가 아닌 서비스명을 사용합니다.
        user: CDC용 Oracle 사용자 계정.
        password: 비밀번호. 환경변수(${ORACLE_PASSWORD:})로 관리를 권장합니다.
        pool_min: 커넥션 풀 최소 연결 수. CDC는 보통 1~2개면 충분합니다.
        pool_max: 커넥션 풀 최대 연결 수. LogMiner 쿼리와 메타데이터 쿼리가 병행될 수 있습니다.
    """

    host: str = "localhost"
    port: int = 1521
    service_name: str = "ORCLPDB1"
    user: str = "cdc_user"
    password: str = ""
    pool_min: int = 2
    pool_max: int = 5

    @property
    def dsn(self) -> str:
        """oracledb Easy Connect 형식의 DSN 문자열을 생성합니다.

        형식: host:port/service_name (예: "192.168.1.100:1521/ORCLPDB1")
        """
        return f"{self.host}:{self.port}/{self.service_name}"


class PostgreSQLConfig(BaseModel):
    """PostgreSQL 타겟 데이터베이스 접속 설정.

    psycopg2 ThreadedConnectionPool에 전달되는 파라미터를 정의합니다.

    Attributes:
        host: PostgreSQL 호스트 주소.
        port: PostgreSQL 포트 (기본 5432).
        database: 타겟 데이터베이스명.
        user: CDC용 PostgreSQL 사용자 계정.
        password: 비밀번호. 환경변수(${PG_PASSWORD:})로 관리를 권장합니다.
        pool_min: 커넥션 풀 최소 연결 수.
        pool_max: 커넥션 풀 최대 연결 수. 배치 적용 + 체크포인트 저장에 사용됩니다.
    """

    host: str = "localhost"
    port: int = 5432
    database: str = "target_db"
    user: str = "cdc_user"
    password: str = ""
    pool_min: int = 2
    pool_max: int = 5


class TableMapping(BaseModel):
    """소스(Oracle) → 타겟(PostgreSQL) 테이블 매핑 정보.

    각 Oracle 테이블이 어떤 PostgreSQL 테이블로 복제되는지,
    그리고 멱등성 보장에 사용할 Primary Key 컬럼을 정의합니다.

    Attributes:
        owner: Oracle 스키마(소유자) 이름 (예: "HR"). 대문자 사용.
        table: Oracle 테이블 이름 (예: "EMPLOYEES"). 대문자 사용.
        target_schema: PostgreSQL 스키마 이름 (기본 "public").
        target_table: PostgreSQL 테이블 이름 (소문자 권장).
        primary_key: PK 컬럼명 리스트 (Oracle 컬럼명, 대문자).
                     INSERT ON CONFLICT와 UPDATE/DELETE WHERE 절에 사용됩니다.
                     복합 PK도 지원: ["ORDER_ID", "LINE_NUM"]
    """

    owner: str
    table: str
    target_schema: str = "public"
    target_table: str
    primary_key: list[str]

    @property
    def source_full_name(self) -> str:
        """Oracle 정규화된 테이블명 (예: "HR.EMPLOYEES").

        ChangeEvent.full_table_name과 매칭하여 매핑을 조회하는 키로 사용됩니다.
        """
        return f"{self.owner}.{self.table}"


class LogMinerOptions(BaseModel):
    """DBMS_LOGMNR.START_LOGMNR의 OPTIONS 비트마스크 설정.

    각 플래그는 Oracle LogMiner의 동작 방식을 제어합니다.

    Attributes:
        dict_from_online_catalog: True이면 온라인 데이터 딕셔너리를 사용합니다.
            비트값: 64 (DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG).
            별도 딕셔너리 파일 생성이 불필요하지만, DDL 변경 중에는 부정확할 수 있습니다.
        committed_data_only: True이면 커밋된 트랜잭션의 변경만 반환합니다.
            비트값: 256 (DBMS_LOGMNR.COMMITTED_DATA_ONLY).
            롤백된 트랜잭션이 자동 필터링되어, 별도의 트랜잭션 버퍼링이 불필요합니다.
            AWS DMS의 기본 방식이기도 합니다.
        no_rowid_in_stmt: True이면 SQL_REDO에 ROWID 조건을 포함하지 않습니다.
            비트값: 65536 (DBMS_LOGMNR.NO_ROWID_IN_STMT).
            PostgreSQL에는 Oracle ROWID 개념이 없으므로, 이 옵션을 켜서
            불필요한 WHERE ROWID = '...' 조건을 제거합니다.
    """

    dict_from_online_catalog: bool = True
    committed_data_only: bool = True
    no_rowid_in_stmt: bool = True


class CDCSettings(BaseModel):
    """CDC 메인 루프의 동작 파라미터.

    Attributes:
        batch_size: PostgreSQL에 한 번의 트랜잭션으로 적용할 최대 이벤트 수.
            크게 설정하면 처리량(throughput)이 향상되지만, 실패 시 재처리 범위가 넓어집니다.
            권장 범위: 500~2000.
        poll_interval_sec: 새 변경이 없을 때 다음 폴링까지 대기 시간(초).
            짧으면 지연시간(latency)이 줄지만, Oracle에 부하가 증가합니다.
            권장 범위: 1~5.
        max_scn_range: 한 번의 LogMiner 세션에서 처리할 최대 SCN 범위.
            너무 크면 LogMiner가 처리할 redo 양이 많아져 메모리 사용이 증가합니다.
            너무 작으면 폴링 횟수가 증가합니다.
            권장 범위: 50000~200000.
        logminer_options: LogMiner START_LOGMNR 옵션 플래그.
    """

    batch_size: int = 500
    poll_interval_sec: float = 2.0
    max_scn_range: int = 100000
    logminer_options: LogMinerOptions = Field(default_factory=LogMinerOptions)


class CheckpointConfig(BaseModel):
    """체크포인트 저장 방식 설정.

    두 가지 저장 방식을 지원합니다:
        - "postgresql": _cdc_checkpoint 테이블에 저장. DML 적용과 같은
          트랜잭션으로 갱신하여 exactly-once 전달을 보장합니다. (권장)
        - "file": JSON 파일로 저장. 원자적 쓰기(temp+rename)를 사용하지만,
          DML 적용과 별도이므로 at-least-once 전달이 됩니다.

    Attributes:
        type: 저장 방식 ("file" 또는 "postgresql").
        file_path: type="file"일 때 체크포인트 파일 경로.
        pg_table: type="postgresql"일 때 체크포인트 테이블명.
    """

    type: Literal["file", "postgresql"] = "postgresql"
    file_path: str = "./checkpoint.json"
    pg_table: str = "_cdc_checkpoint"


class LoggingConfig(BaseModel):
    """Python logging 설정.

    Attributes:
        level: 로그 레벨 문자열 (DEBUG, INFO, WARNING, ERROR, CRITICAL).
               DEBUG: 로그 파일 탐색, LogMiner 세션 상세 정보 출력.
               INFO: 배치 적용 요약, 폴링 주기 상태 출력. (운영 환경 권장)
        format: Python logging 포맷 문자열.
    """

    level: str = "INFO"
    format: str = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"


class AppConfig(BaseModel):
    """CDC 애플리케이션 최상위 설정 모델.

    YAML 설정 파일의 루트 구조와 1:1로 대응됩니다.
    load_config() 함수를 통해 YAML → 환경변수 치환 → Pydantic 검증 순서로
    로드됩니다.

    Attributes:
        oracle: Oracle 소스 DB 접속 설정.
        postgresql: PostgreSQL 타겟 DB 접속 설정.
        tables: 복제 대상 테이블 매핑 목록.
        cdc: CDC 동작 파라미터 (배치 크기, 폴링 주기 등).
        checkpoint: 체크포인트 저장 방식 설정.
        logging: 로깅 레벨/포맷 설정.
    """

    oracle: OracleConfig = Field(default_factory=OracleConfig)
    postgresql: PostgreSQLConfig = Field(default_factory=PostgreSQLConfig)
    tables: list[TableMapping] = Field(default_factory=list)
    cdc: CDCSettings = Field(default_factory=CDCSettings)
    checkpoint: CheckpointConfig = Field(default_factory=CheckpointConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)


def load_config(config_path: str | Path) -> AppConfig:
    """YAML 설정 파일을 로드하고 검증합니다.

    처리 순서:
        1. YAML 파일을 읽어 Python dict/list로 파싱 (yaml.safe_load)
        2. 모든 문자열 값에서 ${ENV_VAR:default} 패턴을 환경변수로 치환
        3. Pydantic model_validate로 타입 변환 및 유효성 검증

    Args:
        config_path: YAML 설정 파일 경로 (상대/절대 경로 모두 가능).

    Returns:
        검증 완료된 AppConfig 인스턴스.

    Raises:
        FileNotFoundError: 설정 파일이 존재하지 않을 때.
        yaml.YAMLError: YAML 파싱 실패 시.
        pydantic.ValidationError: 설정값 타입/제약조건 위반 시.
    """
    path = Path(config_path)
    with open(path) as f:
        raw = yaml.safe_load(f)

    substituted = _walk_and_substitute(raw)
    return AppConfig.model_validate(substituted)
