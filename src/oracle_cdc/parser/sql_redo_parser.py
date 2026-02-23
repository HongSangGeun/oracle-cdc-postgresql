"""LogMiner SQL_REDO 문자열 파서.

LogMiner가 V$LOGMNR_CONTENTS.SQL_REDO 컬럼에 생성하는 DML 문장을
파싱하여 구조화된 컬럼-값 쌍으로 변환합니다.

LogMiner SQL_REDO 형식의 특징:
    - 모든 식별자(스키마, 테이블, 컬럼)가 큰따옴표로 감싸짐: "HR"."EMPLOYEES"
    - 문자열 값은 작은따옴표: 'John'
    - Oracle 함수로 타입 표현: TO_DATE('...','...'), HEXTORAW('...')
    - NULL 키워드
    - 숫자 리터럴: 123, 45.67

지원하는 SQL_REDO 형식:
    INSERT INTO "OWNER"."TABLE"("COL1","COL2",...) VALUES (val1,val2,...);
    UPDATE "OWNER"."TABLE" SET "COL1" = val1, "COL2" = val2 WHERE "COL3" = val3 AND "COL4" = val4;
    DELETE FROM "OWNER"."TABLE" WHERE "COL1" = val1 AND "COL2" = val2;

파싱 전략:
    1단계: 정규식으로 DML 유형을 판별하고 주요 절(SET, WHERE, VALUES)을 추출합니다.
    2단계: 상태 머신(state machine) 토크나이저로 값 목록을 개별 토큰으로 분리합니다.
           작은따옴표 내부, 괄호 중첩(함수 인자) 등을 올바르게 처리합니다.
    3단계: 컬럼명-값 쌍으로 ChangeEvent를 생성합니다.

파이프라인 내 위치:
    CSFAssembler → [parse_sql_redo()] → ChangeEvent → value_converter → PGWriter

주의: 이 파서는 값을 문자열 상태 그대로 반환합니다 (예: "'John'", "NULL", "TO_DATE(...)").
      Python 타입으로의 변환은 value_converter.convert_value()가 담당합니다.
"""

from __future__ import annotations

import logging
import re
from typing import Any

from oracle_cdc.errors import ParseError
from oracle_cdc.models import ChangeEvent, OperationType

logger = logging.getLogger(__name__)

# ============================================================================
# DML 유형별 정규식 패턴
# ============================================================================
# 각 정규식은 SQL_REDO 문자열 전체를 매칭하며, 캡처 그룹으로 주요 구성 요소를 추출합니다.
# re.DOTALL: '.'이 줄바꿈도 매칭 (CSF 조립 후 SQL에 줄바꿈이 포함될 수 있음)

# INSERT 패턴:
#   그룹1: OWNER (스키마), 그룹2: TABLE (테이블명)
#   그룹3: 컬럼 목록 ("COL1","COL2",...)
#   그룹4: 값 목록 (val1,val2,...)
_INSERT_RE = re.compile(
    r'INSERT\s+INTO\s+"([^"]+)"\."([^"]+)"\s*\(([^)]+)\)\s*VALUES\s*\((.+)\)\s*;?\s*$',
    re.IGNORECASE | re.DOTALL,
)

# UPDATE 패턴:
#   그룹1: OWNER, 그룹2: TABLE
#   그룹3: SET 절 ("COL1" = val1, "COL2" = val2)
#   그룹4: WHERE 절 ("COL3" = val3 AND "COL4" = val4)
_UPDATE_RE = re.compile(
    r'UPDATE\s+"([^"]+)"\."([^"]+)"\s+SET\s+(.+?)\s+WHERE\s+(.+?)\s*;?\s*$',
    re.IGNORECASE | re.DOTALL,
)

# DELETE 패턴:
#   그룹1: OWNER, 그룹2: TABLE
#   그룹3: WHERE 절
_DELETE_RE = re.compile(
    r'DELETE\s+FROM\s+"([^"]+)"\."([^"]+)"\s+WHERE\s+(.+?)\s*;?\s*$',
    re.IGNORECASE | re.DOTALL,
)


def _tokenize_values(s: str) -> list[str]:
    """상태 머신 기반 토크나이저: 쉼표로 구분된 SQL 값을 개별 토큰으로 분리합니다.

    VALUES 절의 값 목록을 파싱합니다.
    단순한 split(',')로는 처리할 수 없는 케이스들을 상태 머신으로 해결합니다:

    처리 가능한 값 유형:
      - 작은따옴표 문자열: 'value', 이스케이프된 따옴표 '' 포함
      - 함수 호출: TO_DATE('2024-01-15','YYYY-MM-DD') 내부의 쉼표는 구분자가 아님
      - NULL 키워드
      - 숫자 리터럴: 123, 45.67
      - 중첩 괄호: 함수 인자 내부의 괄호

    상태 변수:
      - in_quote: 작은따옴표 내부인지 여부
      - depth: 괄호 중첩 깊이 (0일 때만 쉼표가 구분자로 동작)

    예시:
      입력: "1,'John',TO_DATE('2024-01-15','YYYY-MM-DD'),NULL"
      출력: ["1", "'John'", "TO_DATE('2024-01-15','YYYY-MM-DD')", "NULL"]

    Args:
        s: VALUES 절 내부의 값 목록 문자열.

    Returns:
        개별 값 문자열의 리스트 (양쪽 공백 제거됨).
    """
    tokens = []
    current = []
    i = 0
    n = len(s)
    depth = 0  # parenthesis nesting depth
    in_quote = False

    while i < n:
        ch = s[i]

        if in_quote:
            current.append(ch)
            if ch == "'":
                # Check for escaped quote ''
                if i + 1 < n and s[i + 1] == "'":
                    current.append(s[i + 1])
                    i += 2
                    continue
                else:
                    in_quote = False
            i += 1
            continue

        if ch == "'":
            in_quote = True
            current.append(ch)
            i += 1
            continue

        if ch == "(":
            depth += 1
            current.append(ch)
            i += 1
            continue

        if ch == ")":
            depth -= 1
            current.append(ch)
            i += 1
            continue

        if ch == "," and depth == 0:
            tokens.append("".join(current).strip())
            current = []
            i += 1
            continue

        current.append(ch)
        i += 1

    # Last token
    if current:
        tokens.append("".join(current).strip())

    return tokens


def _parse_column_list(s: str) -> list[str]:
    """큰따옴표로 감싼 컬럼명 목록을 파싱합니다.

    INSERT 문의 컬럼 목록 부분을 파싱합니다.
    LogMiner는 항상 큰따옴표로 컬럼명을 감싸므로, 따옴표를 제거하여 반환합니다.

    예시:
        입력: '"EMPLOYEE_ID","NAME","SALARY"'
        출력: ['EMPLOYEE_ID', 'NAME', 'SALARY']

    Args:
        s: 쉼표로 구분된 큰따옴표 컬럼명 문자열.

    Returns:
        컬럼명 문자열 리스트 (따옴표 제거됨).
    """
    cols = []
    for part in s.split(","):
        col = part.strip().strip('"')
        if col:
            cols.append(col)
    return cols


def _parse_assignments(s: str) -> list[tuple[str, str]]:
    """SET 절 또는 WHERE 절의 컬럼=값 할당문을 파싱합니다.

    두 가지 형식을 처리합니다:
      SET 절:   "COL1" = val1, "COL2" = val2        (쉼표로 구분)
      WHERE 절: "COL1" = val1 AND "COL2" = val2     (AND로 구분)

    IS NULL 패턴도 처리합니다:
      WHERE "COL1" = val1 AND "COL2" IS NULL

    _split_on_and_or_comma()로 먼저 개별 할당문으로 분리한 후,
    각 할당문에서 "컬럼명" = 값 패턴을 추출합니다.

    Args:
        s: SET 절 또는 WHERE 절 문자열.

    Returns:
        (컬럼명, 원시 값 문자열) 튜플의 리스트.
        예: [("NAME", "'Jane'"), ("SALARY", "60000")]
    """
    pairs = []
    # Split on comma (SET) or AND (WHERE), respecting quotes and parens
    # We use a state machine to split correctly
    parts = _split_on_and_or_comma(s)

    for part in parts:
        part = part.strip()
        if not part:
            continue
        # Match "COLUMN" = value or "COLUMN" IS NULL
        m = re.match(r'"([^"]+)"\s*=\s*(.+)', part, re.DOTALL)
        if m:
            pairs.append((m.group(1), m.group(2).strip()))
            continue
        m = re.match(r'"([^"]+)"\s+IS\s+NULL', part, re.IGNORECASE)
        if m:
            pairs.append((m.group(1), "NULL"))
            continue

    return pairs


def _split_on_and_or_comma(s: str) -> list[str]:
    """할당문 문자열을 ' AND ' 또는 ','로 분리합니다 (따옴표/괄호 내부는 무시).

    _parse_assignments()의 내부 헬퍼로, SET 절(쉼표 구분)과
    WHERE 절(AND 구분)을 동일한 로직으로 처리합니다.

    상태 머신으로 작은따옴표 내부와 괄호 중첩을 추적하여,
    구분자가 값 내부에 있는 경우(예: TO_DATE('2024-01-15','...'))를
    올바르게 건너뜁니다.

    Args:
        s: 분리할 문자열.

    Returns:
        개별 할당문 문자열의 리스트.
    """
    parts = []
    current = []
    i = 0
    n = len(s)
    in_quote = False
    depth = 0

    while i < n:
        ch = s[i]

        if in_quote:
            current.append(ch)
            if ch == "'":
                if i + 1 < n and s[i + 1] == "'":
                    current.append(s[i + 1])
                    i += 2
                    continue
                else:
                    in_quote = False
            i += 1
            continue

        if ch == "'":
            in_quote = True
            current.append(ch)
            i += 1
            continue

        if ch == "(":
            depth += 1
            current.append(ch)
            i += 1
            continue

        if ch == ")":
            depth -= 1
            current.append(ch)
            i += 1
            continue

        if depth == 0:
            # Check for ' AND ' (case-insensitive)
            if s[i : i + 5].upper() == " AND " and not in_quote:
                parts.append("".join(current).strip())
                current = []
                i += 5
                continue

            # Check for comma
            if ch == ",":
                parts.append("".join(current).strip())
                current = []
                i += 1
                continue

        current.append(ch)
        i += 1

    if current:
        parts.append("".join(current).strip())

    return parts


def parse_sql_redo(
    sql_redo: str, scn: int = 0, timestamp: str | None = None,
    xid: str | None = None, rs_id: str | None = None,
    ssn: int | None = None, row_id: str | None = None,
) -> ChangeEvent:
    """Parse a LogMiner SQL_REDO string into a ChangeEvent.

    Args:
        sql_redo: The SQL_REDO string from V$LOGMNR_CONTENTS.
        scn: The SCN of the change.
        timestamp: The timestamp of the change.
        xid: Transaction ID.
        rs_id: Redo record set ID.
        ssn: SQL sequence number.
        row_id: Row ID.

    Returns:
        A ChangeEvent with parsed column values.

    Raises:
        ParseError: If the SQL_REDO cannot be parsed.
    """
    sql = sql_redo.strip()

    # Try INSERT
    m = _INSERT_RE.match(sql)
    if m:
        owner, table, cols_str, vals_str = m.group(1), m.group(2), m.group(3), m.group(4)
        columns = _parse_column_list(cols_str)
        values = _tokenize_values(vals_str)

        if len(columns) != len(values):
            raise ParseError(
                f"Column/value count mismatch in INSERT: "
                f"{len(columns)} cols vs {len(values)} vals"
            )

        col_vals = dict(zip(columns, values))
        return ChangeEvent(
            scn=scn,
            operation=OperationType.INSERT,
            owner=owner,
            table_name=table,
            columns=col_vals,
            timestamp=timestamp,
            xid=xid,
            rs_id=rs_id,
            ssn=ssn,
            row_id=row_id,
        )

    # Try UPDATE
    m = _UPDATE_RE.match(sql)
    if m:
        owner, table, set_clause, where_clause = (
            m.group(1), m.group(2), m.group(3), m.group(4),
        )
        new_vals = dict(_parse_assignments(set_clause))
        old_vals = dict(_parse_assignments(where_clause))

        return ChangeEvent(
            scn=scn,
            operation=OperationType.UPDATE,
            owner=owner,
            table_name=table,
            columns=new_vals,
            old_columns=old_vals,
            timestamp=timestamp,
            xid=xid,
            rs_id=rs_id,
            ssn=ssn,
            row_id=row_id,
        )

    # Try DELETE
    m = _DELETE_RE.match(sql)
    if m:
        owner, table, where_clause = m.group(1), m.group(2), m.group(3)
        old_vals = dict(_parse_assignments(where_clause))

        return ChangeEvent(
            scn=scn,
            operation=OperationType.DELETE,
            owner=owner,
            table_name=table,
            columns={},
            old_columns=old_vals,
            timestamp=timestamp,
            xid=xid,
            rs_id=rs_id,
            ssn=ssn,
            row_id=row_id,
        )

    raise ParseError(f"Unsupported SQL_REDO format: {sql[:200]}")
