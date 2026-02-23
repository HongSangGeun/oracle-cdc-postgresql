"""CSF(Continuation SQL Flag) 다중 행 SQL_REDO 조립기.

배경:
    LogMiner가 V$LOGMNR_CONTENTS에 기록하는 SQL_REDO 컬럼에는 길이 제한이 있습니다.
    하나의 DML 문장이 이 제한을 초과하면, Oracle은 SQL_REDO를 여러 행으로 분할합니다.
    이때 마지막 행을 제외한 모든 행에 CSF(Continuation SQL Flag)=1이 설정됩니다.

CSF 동작 원리:
    같은 문장에 속하는 행들은 동일한 (RS_ID, SSN) 쌍을 공유합니다.
    - RS_ID: Redo Record Set ID
    - SSN: SQL Sequence Number

    예시 (3개 행으로 분할된 INSERT):
        RS_ID="0x000A", SSN=1, CSF=1, SQL_REDO="INSERT INTO \"HR\".\"EMP\"(\"ID\",\"NAME\",\"BIO\") VALUES (1,'John',"
        RS_ID="0x000A", SSN=1, CSF=1, SQL_REDO="'This is a very long biography text that exceeds..."
        RS_ID="0x000A", SSN=1, CSF=0, SQL_REDO="the single row limit');"

    조립 결과: 세 행의 SQL_REDO가 연결된 완전한 INSERT 문장.

조립기 동작:
    1. add_row()로 행을 입력합니다.
    2. CSF=1이면 내부 버퍼에 저장하고 None을 반환합니다 (더 조각이 필요).
    3. CSF=0이면 버퍼의 조각들과 현재 행을 결합하여 완전한 행을 반환합니다.
    4. flush()로 미완성 조각을 확인합니다 (정상적으로는 비어야 함).

파이프라인 내 위치:
    LogMinerSession.query_changes() → [CSFAssembler] → sql_redo_parser.parse_sql_redo()
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


class CSFAssembler:
    """다중 행 SQL_REDO 조각을 완전한 문장으로 조립합니다.

    V$LOGMNR_CONTENTS의 행을 순서대로 add_row()에 넣으면,
    CSF 플래그를 보고 자동으로 조각을 결합합니다.

    사용 패턴:
        assembler = CSFAssembler()
        for raw_row in session.query_changes(tables):
            complete = assembler.add_row(raw_row)
            if complete:
                event = parse_sql_redo(complete["sql_redo"], ...)
        # 세션 종료 후 미완성 조각 확인
        incomplete = assembler.flush()

    Attributes:
        _buffer: (rs_id, ssn) → 부분 행 딕셔너리. CSF=1인 행을 누적 보관합니다.
    """

    def __init__(self):
        # 키: (rs_id, ssn) 튜플, 값: 첫 번째 조각의 행 딕셔너리 (sql_redo가 누적 연결됨)
        self._buffer: dict[tuple[str, int], dict] = {}

    def add_row(self, row: dict) -> dict | None:
        """행을 입력하고, SQL_REDO가 완성되면 완전한 행을 반환합니다.

        동일한 (rs_id, ssn)의 이전 조각이 버퍼에 있으면 sql_redo를 이어붙이고,
        CSF=0이면 완성된 행을 반환합니다. CSF=1이면 None을 반환하고
        다음 조각을 기다립니다.

        첫 번째 조각의 scn, timestamp, xid 등 메타데이터가 보존되며,
        sql_redo만 후속 조각에서 이어붙여집니다.

        Args:
            row: LogMinerSession.query_changes()가 yield한 딕셔너리.
                 필수 키: 'rs_id', 'ssn', 'csf', 'sql_redo'

        Returns:
            CSF=0일 때: 조립이 완료된 행 딕셔너리 (sql_redo가 연결된 완전한 SQL).
            CSF=1일 때: None (더 조각이 필요).
        """
        rs_id = row.get("rs_id", "")
        ssn = row.get("ssn", 0)
        csf = row.get("csf", 0)
        key = (rs_id, ssn)

        if key in self._buffer:
            # 이전 조각이 있으면 sql_redo를 이어붙임
            buffered = self._buffer[key]
            buffered["sql_redo"] = (buffered.get("sql_redo") or "") + (
                row.get("sql_redo") or ""
            )
        else:
            # 첫 번째 조각이거나 단일 행 문장
            self._buffer[key] = dict(row)

        if csf == 0:
            # CSF=0: 문장 완성 → 버퍼에서 꺼내서 반환
            complete = self._buffer.pop(key)
            return complete

        # CSF=1: 다음 조각 대기
        return None

    def flush(self) -> list[dict]:
        """버퍼에 남아있는 미완성 조각을 모두 반환하고 버퍼를 비웁니다.

        정상적인 경우 빈 리스트가 반환됩니다.
        비어있지 않다면, SCN 범위 경계에서 SQL_REDO가 잘린 것으로,
        해당 문장은 불완전하여 파싱할 수 없습니다.

        CDC 메인 루프에서는 미완성 조각을 경고 로그와 함께 버립니다.
        다음 폴링에서 해당 SCN 이후부터 다시 읽으므로 데이터 손실은 없습니다.

        Returns:
            미완성 행 딕셔너리 리스트.
        """
        remaining = list(self._buffer.values())
        if remaining:
            logger.warning(
                "CSF assembler flushing %d incomplete fragments", len(remaining)
            )
        self._buffer.clear()
        return remaining

    @property
    def pending_count(self) -> int:
        """현재 버퍼에 대기 중인 미완성 조각 수."""
        return len(self._buffer)
