# Oracle CDC to PostgreSQL 사용설명서

Oracle LogMiner 기반 CDC(Change Data Capture) 프로그램입니다. Oracle 19c+ redo log를 읽어 변경 데이터를 PostgreSQL로 실시간 복제합니다.

---

## 목차

1. [시스템 요구사항](#1-시스템-요구사항)
2. [설치](#2-설치)
3. [Oracle 사전 설정](#3-oracle-사전-설정)
4. [PostgreSQL 사전 설정](#4-postgresql-사전-설정)
5. [설정 파일 작성](#5-설정-파일-작성)
6. [실행](#6-실행)
7. [운영 가이드](#7-운영-가이드)
8. [아키텍처](#8-아키텍처)
9. [트러블슈팅](#9-트러블슈팅)

---

## 1. 시스템 요구사항

| 구분 | 요구사항 |
|------|----------|
| Python | 3.10 이상 |
| Oracle | 19c 이상 (ARCHIVELOG 모드) |
| PostgreSQL | 12 이상 |
| Oracle Client | python-oracledb Thin 모드 사용 시 별도 클라이언트 불필요 |

## 2. 설치

```bash
# 저장소 클론 후 프로젝트 디렉토리로 이동
cd CDC

# 패키지 설치 (editable 모드)
pip install -e .

# 개발/테스트 의존성 포함 설치
pip install -e ".[dev]"

# 설치 확인
python -m oracle_cdc --help
```

### 의존성 목록

| 패키지 | 용도 |
|--------|------|
| `oracledb` | Oracle 데이터베이스 연결 |
| `psycopg2-binary` | PostgreSQL 연결 |
| `pyyaml` | YAML 설정 파일 파싱 |
| `pydantic` | 설정값 검증 |

## 3. Oracle 사전 설정

CDC 동작에 필요한 Oracle 설정입니다. **DBA 권한**으로 수행합니다.

### 3.1 ARCHIVELOG 모드 활성화

```sql
-- 현재 모드 확인
SELECT LOG_MODE FROM V$DATABASE;

-- ARCHIVELOG가 아닌 경우 (DB 재시작 필요)
SHUTDOWN IMMEDIATE;
STARTUP MOUNT;
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
```

### 3.2 Supplemental Logging 활성화

```sql
-- 최소 supplemental logging (필수)
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

-- 확인
SELECT SUPPLEMENTAL_LOG_DATA_MIN FROM V$DATABASE;
-- 결과: YES 또는 IMPLICIT
```

대상 테이블에 PK 기반 supplemental logging을 추가하면 UPDATE/DELETE 성능이 향상됩니다:

```sql
ALTER TABLE HR.EMPLOYEES ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;
ALTER TABLE HR.DEPARTMENTS ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;
```

### 3.3 CDC 전용 사용자 생성 및 권한 부여

```sql
-- 사용자 생성
CREATE USER cdc_user IDENTIFIED BY "your_password";
ALTER USER cdc_user DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;

-- 필수 권한
GRANT CREATE SESSION TO cdc_user;
GRANT SELECT ANY TRANSACTION TO cdc_user;
GRANT LOGMINING TO cdc_user;
GRANT SELECT_CATALOG_ROLE TO cdc_user;

-- LogMiner 실행 권한
GRANT EXECUTE ON DBMS_LOGMNR TO cdc_user;
GRANT EXECUTE ON DBMS_LOGMNR_D TO cdc_user;

-- V$ 뷰 접근 권한
GRANT SELECT ON V_$DATABASE TO cdc_user;
GRANT SELECT ON V_$LOG TO cdc_user;
GRANT SELECT ON V_$LOGFILE TO cdc_user;
GRANT SELECT ON V_$ARCHIVED_LOG TO cdc_user;
GRANT SELECT ON V_$LOGMNR_CONTENTS TO cdc_user;

-- 대상 테이블 SELECT 권한
GRANT SELECT ON HR.EMPLOYEES TO cdc_user;
GRANT SELECT ON HR.DEPARTMENTS TO cdc_user;
```

## 4. PostgreSQL 사전 설정

### 4.1 대상 데이터베이스 및 사용자 생성

```sql
CREATE USER cdc_user WITH PASSWORD 'your_password';
CREATE DATABASE target_db OWNER cdc_user;
```

### 4.2 대상 테이블 생성

Oracle 소스 테이블에 대응하는 PostgreSQL 테이블을 미리 생성합니다. 타입 매핑 참고표:

| Oracle | PostgreSQL |
|--------|-----------|
| NUMBER(p,s) | NUMERIC(p,s) |
| VARCHAR2(n) | VARCHAR(n) |
| DATE | TIMESTAMP |
| TIMESTAMP | TIMESTAMP |
| CLOB | TEXT |
| BLOB | BYTEA |
| RAW(n) | BYTEA |

예시:

```sql
CREATE TABLE public.employees (
    employee_id   NUMERIC PRIMARY KEY,
    name          VARCHAR(100),
    salary        NUMERIC(10,2),
    hire_date     TIMESTAMP,
    department_id NUMERIC
);

CREATE TABLE public.departments (
    department_id NUMERIC PRIMARY KEY,
    department_name VARCHAR(100)
);
```

## 5. 설정 파일 작성

`config/cdc_config.yaml` 파일을 환경에 맞게 수정합니다.

```yaml
# ============================================================
# Oracle 소스 데이터베이스 접속 정보
# ============================================================
oracle:
  host: ${ORACLE_HOST:192.168.1.100}    # 환경변수 또는 기본값
  port: ${ORACLE_PORT:1521}
  service_name: ${ORACLE_SERVICE:ORCLPDB1}
  user: ${ORACLE_USER:cdc_user}
  password: ${ORACLE_PASSWORD:}          # 환경변수 사용 권장
  pool_min: 2
  pool_max: 5

# ============================================================
# PostgreSQL 타겟 데이터베이스 접속 정보
# ============================================================
postgresql:
  host: ${PG_HOST:192.168.1.200}
  port: ${PG_PORT:5432}
  database: ${PG_DATABASE:target_db}
  user: ${PG_USER:cdc_user}
  password: ${PG_PASSWORD:}
  pool_min: 2
  pool_max: 5

# ============================================================
# 복제 대상 테이블 목록
# ============================================================
tables:
  - owner: HR                        # Oracle 스키마
    table: EMPLOYEES                  # Oracle 테이블명
    target_schema: public             # PostgreSQL 스키마
    target_table: employees           # PostgreSQL 테이블명
    primary_key: [EMPLOYEE_ID]        # PK 컬럼 (멱등성 보장에 사용)

  - owner: HR
    table: DEPARTMENTS
    target_schema: public
    target_table: departments
    primary_key: [DEPARTMENT_ID]

# ============================================================
# CDC 동작 설정
# ============================================================
cdc:
  batch_size: 500                     # PG에 한 번에 적용할 이벤트 수
  poll_interval_sec: 2                # 변경 없을 때 대기 시간 (초)
  max_scn_range: 100000               # 한 번에 처리할 최대 SCN 범위
  logminer_options:
    dict_from_online_catalog: true    # 온라인 카탈로그에서 딕셔너리 참조
    committed_data_only: true         # 커밋된 트랜잭션만 처리
    no_rowid_in_stmt: true            # SQL_REDO에 ROWID 제외

# ============================================================
# 체크포인트 설정 (재시작 시 이어서 처리)
# ============================================================
checkpoint:
  type: postgresql                    # "postgresql" 또는 "file"
  file_path: ./checkpoint.json        # type=file일 때 파일 경로
  pg_table: _cdc_checkpoint           # type=postgresql일 때 테이블명

# ============================================================
# 로깅 설정
# ============================================================
logging:
  level: INFO                         # DEBUG, INFO, WARNING, ERROR
  format: "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
```

### 5.1 환경변수 치환

설정 파일에서 `${ENV_VAR:default}` 문법으로 환경변수를 참조할 수 있습니다. 비밀번호 같은 민감 정보는 환경변수로 관리하세요.

```bash
export ORACLE_PASSWORD='oracle_secret'
export PG_PASSWORD='pg_secret'
```

### 5.2 주요 설정 항목 설명

| 항목 | 설명 | 권장값 |
|------|------|--------|
| `batch_size` | PG 단일 트랜잭션에 포함할 이벤트 수. 크면 처리량 증가, 실패 시 재처리 범위 증가 | 500~1000 |
| `poll_interval_sec` | 새 변경이 없을 때 다음 폴링까지 대기 시간 | 1~5 |
| `max_scn_range` | 한 LogMiner 세션에서 처리할 최대 SCN 범위. 너무 크면 메모리 사용 증가 | 50000~200000 |
| `checkpoint.type` | `postgresql`: DML과 같은 트랜잭션으로 체크포인트 저장 (exactly-once). `file`: JSON 파일 저장 (at-least-once) | postgresql |

## 6. 실행

### 6.1 사전 조건 검증

CDC 실행 전 Oracle 설정이 올바른지 확인합니다:

```bash
python -m oracle_cdc --config config/cdc_config.yaml --check
```

정상 출력:
```
2024-01-15 10:00:00 [INFO] oracle_cdc.source.prereq_checker: ARCHIVELOG mode: OK
2024-01-15 10:00:00 [INFO] oracle_cdc.source.prereq_checker: Supplemental logging: OK
2024-01-15 10:00:00 [INFO] oracle_cdc.source.prereq_checker: LogMiner privileges: OK
2024-01-15 10:00:00 [INFO] oracle_cdc.source.prereq_checker: Table/view access: OK
2024-01-15 10:00:00 [INFO] oracle_cdc.source.prereq_checker: All Oracle prerequisites passed
```

### 6.2 CDC 시작

```bash
python -m oracle_cdc --config config/cdc_config.yaml
```

또는 환경변수와 함께:

```bash
ORACLE_PASSWORD='secret' PG_PASSWORD='secret' \
  python -m oracle_cdc --config config/cdc_config.yaml
```

### 6.3 백그라운드 실행

```bash
nohup python -m oracle_cdc --config config/cdc_config.yaml \
  > /var/log/oracle_cdc.log 2>&1 &
```

### 6.4 정상 종료

`Ctrl+C` 또는 `SIGTERM` 시그널을 보내면 현재 배치를 완료한 후 안전하게 종료됩니다:

```bash
kill -TERM <PID>
```

로그 출력:
```
[INFO] Received SIGTERM, initiating graceful shutdown...
[INFO] Applied batch of 42 events (last SCN=1234567, total=5042)
[INFO] CDC shutdown complete
```

### 6.5 단위 테스트

```bash
pytest tests/ -v
```

## 7. 운영 가이드

### 7.1 체크포인트와 재시작

- CDC는 마지막으로 처리한 SCN을 체크포인트에 저장합니다.
- 프로세스 재시작 시 체크포인트에서 이어서 처리합니다.
- `checkpoint.type: postgresql` 사용 시 DML 적용과 체크포인트 갱신이 같은 트랜잭션에서 수행되어 **exactly-once** 보장됩니다.
- INSERT는 `ON CONFLICT DO UPDATE`로 처리되므로, 재시작으로 인한 중복 적용에도 멱등성이 보장됩니다.

### 7.2 체크포인트 확인

PostgreSQL 체크포인트 조회:

```sql
SELECT * FROM _cdc_checkpoint;
--  id | last_scn  | last_timestamp | last_xid | updated_at
--  1  | 12345678  | ...            | ...      | 2024-01-15 10:30:00
```

파일 체크포인트 조회:

```bash
cat checkpoint.json
```

### 7.3 체크포인트 초기화

특정 SCN부터 다시 시작하려면:

```sql
-- PostgreSQL 체크포인트 수정
UPDATE _cdc_checkpoint SET last_scn = 10000000 WHERE id = 1;
```

또는 체크포인트를 삭제하면 현재 SCN부터 새로 시작합니다:

```sql
DELETE FROM _cdc_checkpoint;
```

### 7.4 테이블 추가

1. `cdc_config.yaml`의 `tables` 섹션에 새 테이블 추가
2. Oracle에서 supplemental logging 추가: `ALTER TABLE OWNER.TABLE ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;`
3. Oracle CDC 사용자에 SELECT 권한 부여
4. PostgreSQL에 대상 테이블 생성
5. CDC 프로세스 재시작

### 7.5 모니터링

로그 레벨을 `INFO`로 설정하면 배치 적용마다 진행 상황이 출력됩니다:

```
[INFO] Applied batch of 500 events (last SCN=1234567, total=15000)
[INFO] Poll complete: 823 events, SCN 1200000 -> 1300000
```

`DEBUG` 레벨에서는 로그 파일 탐색, LogMiner 세션 상세 정보가 추가로 출력됩니다.

### 7.6 성능 튜닝

| 상황 | 조정 방법 |
|------|-----------|
| 처리량이 부족 | `batch_size` 증가 (1000~2000) |
| 메모리 사용 과다 | `max_scn_range` 감소 |
| 대기 시간이 김 | `poll_interval_sec` 감소 (0.5~1) |
| Oracle 부하 최소화 | `poll_interval_sec` 증가, `max_scn_range` 감소 |

## 8. 아키텍처

### 8.1 전체 흐름

```
Oracle DB                          CDC Process                      PostgreSQL
─────────                          ───────────                      ──────────
 Redo Log  ──→  LogFileManager     (로그 파일 탐색)
                     │
                LogMinerSession    (ADD_LOGFILE → START → QUERY)
                     │
                CSFAssembler       (다중 행 SQL_REDO 조립)
                     │
                SqlRedoParser      (INSERT/UPDATE/DELETE 파싱)
                     │
                ValueConverter     (TO_DATE, HEXTORAW 등 변환)
                     │
                BatchApplier ────→ PGWriter ──→  대상 테이블
                     │                              │
                CheckpointStore ──────────────→  _cdc_checkpoint
                (같은 트랜잭션)
```

### 8.2 주요 설계 결정

| 결정 | 선택 | 이유 |
|------|------|------|
| CONTINUOUS_MINE 대체 | LogFileManager로 V$ARCHIVED_LOG + V$LOG 직접 조회 | Oracle 19c에서 CONTINUOUS_MINE 제거됨 |
| COMMITTED_DATA_ONLY | 사용 | 미완료 트랜잭션 필터링 불필요, AWS DMS 기본 방식 |
| INSERT 전략 | ON CONFLICT DO UPDATE | 재시작 시 멱등성 보장 |
| 체크포인트 | PG 테이블 (DML과 같은 TX) | exactly-once 보장 |
| SQL_REDO 파싱 | regex + 상태머신 토크나이저 | LogMiner 출력이 예측 가능한 형식 |
| 동기/비동기 | 동기 (single-thread) | 순서 보장, 구현 단순성 |

### 8.3 프로젝트 구조

```
CDC/
├── pyproject.toml                 # 빌드/의존성 설정
├── config/
│   └── cdc_config.yaml            # YAML 설정 파일
├── src/oracle_cdc/
│   ├── __main__.py                # CLI 진입점
│   ├── app.py                     # 메인 CDC 루프 오케스트레이터
│   ├── config.py                  # Pydantic 설정 모델
│   ├── models.py                  # ChangeEvent, Checkpoint 모델
│   ├── errors.py                  # 예외 계층 + retry 데코레이터
│   ├── source/                    # Oracle 소스 모듈
│   │   ├── oracle_conn.py         #   커넥션 풀
│   │   ├── prereq_checker.py      #   사전 조건 검증
│   │   ├── log_file_manager.py    #   로그 파일 탐색
│   │   └── logminer.py            #   LogMiner 세션 관리
│   ├── parser/                    # SQL_REDO 파싱 모듈
│   │   ├── csf_assembler.py       #   CSF 다중 행 조립
│   │   └── sql_redo_parser.py     #   SQL 파서
│   ├── transform/                 # 데이터 변환 모듈
│   │   ├── type_mapper.py         #   Oracle→PG 타입 매핑
│   │   └── value_converter.py     #   값 변환
│   ├── target/                    # PostgreSQL 타겟 모듈
│   │   ├── pg_conn.py             #   커넥션 풀
│   │   ├── pg_writer.py           #   DML 적용
│   │   └── batch_applier.py       #   배치 처리
│   └── checkpoint/                # 체크포인트 모듈
│       ├── base.py                #   추상 인터페이스
│       ├── file_store.py          #   JSON 파일 저장
│       └── pg_store.py            #   PG 테이블 저장
└── tests/                         # 단위 테스트
```

## 9. 트러블슈팅

### ORA-01291: missing log file

LogMiner가 필요한 아카이브 로그가 삭제된 경우 발생합니다.

**해결**: 체크포인트를 현재 SCN으로 초기화한 후 재시작합니다. 아카이브 로그 보관 정책(`DB_RECOVERY_FILE_DEST_SIZE`, RMAN retention)을 확인하세요.

### ORA-00600 / ORA-01371 during LogMiner

LogMiner 세션 시작 시 발생하는 내부 오류입니다.

**해결**: `max_scn_range`를 줄여 한 번에 처리하는 범위를 줄이세요. Oracle 패치 적용을 권장합니다.

### "Prerequisite check FAILED: Database is not in ARCHIVELOG mode"

**해결**: [3.1절](#31-archivelog-모드-활성화)을 참고하여 ARCHIVELOG 모드를 활성화하세요.

### "Prerequisite check FAILED: Missing privileges"

**해결**: [3.3절](#33-cdc-전용-사용자-생성-및-권한-부여)의 GRANT 문을 모두 실행하세요.

### PostgreSQL "relation does not exist"

대상 테이블이 PostgreSQL에 없는 경우입니다.

**해결**: [4.2절](#42-대상-테이블-생성)을 참고하여 테이블을 먼저 생성하세요. `target_schema`와 `target_table`이 설정과 일치하는지 확인합니다.

### 배치 적용 실패 후 row-by-row fallback 로그

```
[WARNING] Batch apply failed, falling back to row-by-row for 500 events
[ERROR] Failed to apply event SCN=... op=UPDATE table=HR.EMPLOYEES: ...
```

**원인**: 개별 행 적용 오류 (타입 불일치, 제약조건 위반 등). 해당 행은 건너뛰고 나머지는 정상 적용됩니다.

**해결**: 오류 메시지에서 테이블/컬럼 확인 후 PostgreSQL 스키마와 Oracle 데이터 정합성을 점검하세요.

### CDC가 느려지는 경우

1. `batch_size` 증가 시도 (기본 500 → 1000~2000)
2. PostgreSQL에 적절한 인덱스(PK)가 있는지 확인
3. Oracle redo log 생성 속도 대비 `poll_interval_sec` 조정
4. `DEBUG` 로그로 병목 구간 확인
