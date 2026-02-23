"""CDC 이벤트 및 체크포인트 데이터 모델.

이 모듈은 CDC 파이프라인에서 사용하는 핵심 데이터 구조를 정의합니다.

ChangeEvent:
    LogMiner V$LOGMNR_CONTENTS에서 읽은 단일 DML 변경을 표현합니다.
    SQL_REDO 파서(sql_redo_parser.py)가 SQL 문자열을 파싱한 결과물이며,
    변환(value_converter.py) → PostgreSQL 적용(pg_writer.py)으로 이어지는
    파이프라인의 중간 전달 객체입니다.

Checkpoint:
    CDC 프로세스의 진행 상태를 나타내며, 마지막으로 처리한 SCN(System Change Number)을
    저장합니다. 프로세스 재시작 시 이 SCN부터 이어서 처리하여 데이터 손실을 방지합니다.

OperationType:
    INSERT, UPDATE, DELETE DML 연산 유형을 나타내는 열거형입니다.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class OperationType(str, Enum):
    """DML 연산 유형 열거형.

    LogMiner의 OPERATION_CODE와 대응됩니다:
        1 → INSERT
        2 → DELETE
        3 → UPDATE

    str을 상속하여 JSON 직렬화 시 문자열로 자동 변환됩니다.
    """

    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"


@dataclass
class ChangeEvent:
    """LogMiner에서 읽은 단일 DML 변경 이벤트.

    SQL_REDO 파서가 생성하며, 하나의 INSERT/UPDATE/DELETE 연산에 대한
    모든 정보를 담고 있습니다.

    파이프라인 내 위치:
        V$LOGMNR_CONTENTS → CSF 조립 → SQL_REDO 파싱 → [ChangeEvent] → 값 변환 → PG 적용

    Attributes:
        scn: System Change Number. Oracle이 트랜잭션에 부여하는 고유 순서 번호.
             SCN은 단조 증가하며, CDC는 이 값을 기준으로 처리 진행 상태를 추적합니다.
        operation: DML 연산 유형 (INSERT, UPDATE, DELETE).
        owner: Oracle 스키마(소유자) 이름 (예: "HR").
        table_name: Oracle 테이블 이름 (예: "EMPLOYEES").
        columns: 새 컬럼 값 딕셔너리 (컬럼명 → 파싱된 값 문자열).
                 INSERT: 삽입할 전체 컬럼값.
                 UPDATE: SET 절에 지정된 변경 후 값.
                 DELETE: 빈 딕셔너리.
        old_columns: 이전 컬럼 값 딕셔너리 (컬럼명 → 파싱된 값 문자열).
                     INSERT: 빈 딕셔너리.
                     UPDATE: WHERE 절의 변경 전 값 (PK 포함).
                     DELETE: WHERE 절의 삭제 대상 행 식별 값.
        timestamp: LogMiner가 기록한 변경 발생 시각 문자열.
        xid: 트랜잭션 ID. 같은 트랜잭션에 속하는 변경은 동일한 xid를 공유합니다.
        rs_id: Redo Record Set ID. CSF 다중 행 조립 시 동일 문장의 조각을 식별하는 데 사용됩니다.
        ssn: SQL Sequence Number. 동일 rs_id 내에서 문장 순서를 식별합니다.
             (rs_id, ssn) 쌍이 CSF 조립의 키가 됩니다.
        row_id: Oracle ROWID. 변경된 행의 물리적 위치 식별자입니다.
                NO_ROWID_IN_STMT 옵션 사용 시 SQL_REDO에는 포함되지 않지만,
                V$LOGMNR_CONTENTS의 별도 컬럼으로 제공됩니다.
    """

    scn: int
    operation: OperationType
    owner: str
    table_name: str
    columns: dict[str, Any]
    old_columns: dict[str, Any] = field(default_factory=dict)
    timestamp: str | None = None
    xid: str | None = None
    rs_id: str | None = None
    ssn: int | None = None
    row_id: str | None = None

    @property
    def full_table_name(self) -> str:
        """Oracle 정규화된 테이블명을 반환합니다 (예: "HR.EMPLOYEES").

        설정 파일의 TableMapping.source_full_name과 일치하여,
        이 값으로 해당 테이블의 PG 매핑 정보를 조회합니다.
        """
        return f"{self.owner}.{self.table_name}"


@dataclass
class Checkpoint:
    """CDC 처리 진행 상태 (체크포인트).

    프로세스가 마지막으로 성공적으로 처리한 SCN을 기록합니다.
    재시작 시 이 SCN부터 LogMiner 세션을 시작하여 중단 지점 이후의
    변경만 처리합니다.

    저장소 구현:
        - FileCheckpointStore: JSON 파일로 저장 (atomic write via temp+rename)
        - PGCheckpointStore: PostgreSQL 테이블로 저장 (DML과 같은 TX로 exactly-once)

    Attributes:
        last_scn: 마지막으로 처리 완료한 SCN. 다음 폴링은 이 SCN부터 시작합니다.
        last_timestamp: 마지막 처리 시각 (디버깅/모니터링용, 선택적).
        last_xid: 마지막 처리 트랜잭션 ID (디버깅용, 선택적).
    """

    last_scn: int
    last_timestamp: str | None = None
    last_xid: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """체크포인트를 딕셔너리로 변환합니다.

        JSON 직렬화(FileCheckpointStore) 및 SQL 파라미터 바인딩(PGCheckpointStore)에
        사용됩니다.
        """
        return {
            "last_scn": self.last_scn,
            "last_timestamp": self.last_timestamp,
            "last_xid": self.last_xid,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Checkpoint:
        """딕셔너리로부터 Checkpoint 객체를 복원합니다.

        JSON 파일에서 로드한 데이터를 Checkpoint 객체로 역직렬화할 때 사용합니다.

        Args:
            data: to_dict()가 생성한 형식의 딕셔너리.
                  필수 키: "last_scn"
                  선택 키: "last_timestamp", "last_xid"

        Returns:
            복원된 Checkpoint 인스턴스.
        """
        return cls(
            last_scn=data["last_scn"],
            last_timestamp=data.get("last_timestamp"),
            last_xid=data.get("last_xid"),
        )
