"""Oracle SQL_REDO 값 문자열 → Python 타입 변환기.

SQL_REDO 파서(sql_redo_parser.py)가 추출한 원시 값 문자열을
Python 네이티브 타입으로 변환합니다. 변환된 값은 psycopg2의
파라미터 바인딩을 통해 PostgreSQL에 전달됩니다.

변환 규칙 (우선순위 순):
    1. NULL → None
    2. EMPTY_CLOB() → "" (빈 문자열), EMPTY_BLOB() → b"" (빈 바이트)
    3. HEXTORAW('...' ) → bytes (16진수 디코딩)
    4. TO_DATE('...','...') → datetime (Oracle 날짜 포맷을 Python strptime으로 변환)
    5. TO_TIMESTAMP('...','...') → datetime (소수 초 처리 포함)
    6. 숫자 리터럴 → int 또는 float
    7. 작은따옴표 문자열 '...' → str (이스케이프된 '' → ' 변환)
    8. 위 어디에도 해당하지 않으면 원시 문자열 그대로 반환

Oracle 날짜 포맷 → Python strptime 변환:
    YYYY → %Y, MM → %m, DD → %d, HH24 → %H, MI → %M, SS → %S, FF → %f

소수 초(fractional seconds) 처리:
    Oracle FF는 최대 9자리까지 지원하지만, Python %f는 6자리(마이크로초)만 지원합니다.
    9자리를 초과하는 경우 6자리로 절삭하고, 부족한 경우 0으로 패딩합니다.

파이프라인 내 위치:
    parse_sql_redo() → ChangeEvent(columns=원시 문자열) → [convert_row()] → Python 타입 → PGWriter

함수:
    convert_value(raw_value) → Any: 단일 값 변환.
    convert_row(columns) → dict: 딕셔너리의 모든 값을 일괄 변환.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from oracle_cdc.errors import ParseError

# ============================================================================
# Oracle 값 표현 패턴 매처 (정규식)
# ============================================================================
_NULL_RE = re.compile(r"^NULL$", re.I)                                  # NULL 키워드
_NUMERIC_RE = re.compile(r"^-?\d+(\.\d+)?$")                           # 정수/실수 리터럴
_QUOTED_RE = re.compile(r"^'(.*)'$", re.DOTALL)                        # 작은따옴표 문자열
_TO_DATE_RE = re.compile(                                               # TO_DATE('값','포맷')
    r"^TO_DATE\s*\(\s*'([^']*)'\s*,\s*'([^']*)'\s*\)$", re.I
)
_TO_TIMESTAMP_RE = re.compile(                                          # TO_TIMESTAMP('값','포맷')
    r"^TO_TIMESTAMP\s*\(\s*'([^']*)'\s*,\s*'([^']*)'\s*\)$", re.I
)
_HEXTORAW_RE = re.compile(r"^HEXTORAW\s*\(\s*'([0-9A-Fa-f]*)'\s*\)$", re.I)  # HEXTORAW('hex')
_EMPTY_LOB_RE = re.compile(r"^EMPTY_(CLOB|BLOB)\s*\(\s*\)$", re.I)    # EMPTY_CLOB()/EMPTY_BLOB()

# ============================================================================
# Oracle 날짜 포맷 토큰 → Python strptime 토큰 변환 테이블
# ============================================================================
# 긴 토큰(HH24)이 짧은 토큰(HH)보다 먼저 나와야 올바르게 치환됩니다.
# FF9/FF6/FF3/FF는 모두 Python %f(마이크로초)로 매핑되며,
# 실제 자릿수 처리는 convert_value() 내에서 별도로 수행합니다.
_ORACLE_TO_PYTHON_FMT: list[tuple[str, str]] = [
    ("YYYY", "%Y"),    # 4자리 연도
    ("YY", "%y"),      # 2자리 연도
    ("MM", "%m"),      # 월 (01-12)
    ("DD", "%d"),      # 일 (01-31)
    ("HH24", "%H"),    # 24시간제 시 (00-23)
    ("HH12", "%I"),    # 12시간제 시 (01-12)
    ("HH", "%H"),      # 시 (기본 24시간제)
    ("MI", "%M"),      # 분 (00-59)
    ("SS", "%S"),      # 초 (00-59)
    ("FF9", "%f"),     # 소수 초 9자리 → Python 6자리로 절삭
    ("FF6", "%f"),     # 소수 초 6자리
    ("FF3", "%f"),     # 소수 초 3자리 → Python 6자리로 패딩
    ("FF", "%f"),      # 소수 초 (자릿수 미지정)
    ("AM", "%p"),      # 오전/오후 표시
    ("PM", "%p"),      # 오전/오후 표시
]


def _oracle_fmt_to_python(oracle_fmt: str) -> str:
    """Oracle 날짜/타임스탬프 포맷 문자열을 Python strptime 포맷으로 변환합니다.

    Oracle 포맷 토큰을 _ORACLE_TO_PYTHON_FMT 테이블에 따라 순서대로 치환합니다.
    구분자(-, /, :, 공백, .)는 변경 없이 유지됩니다.

    예시:
        "YYYY-MM-DD HH24:MI:SS" → "%Y-%m-%d %H:%M:%S"
        "YYYY-MM-DD HH24:MI:SS.FF" → "%Y-%m-%d %H:%M:%S.%f"

    Args:
        oracle_fmt: Oracle 날짜 포맷 문자열.

    Returns:
        Python strptime 호환 포맷 문자열.
    """
    result = oracle_fmt
    for oracle_token, py_token in _ORACLE_TO_PYTHON_FMT:
        result = result.replace(oracle_token, py_token)
    return result


def convert_value(raw_value: str) -> Any:
    """Convert a raw SQL_REDO value string to a Python object.

    Args:
        raw_value: The raw value string from a parsed SQL_REDO statement.

    Returns:
        Converted Python value: str, int, float, datetime, bytes, or None.
    """
    if raw_value is None:
        return None

    val = raw_value.strip()

    # NULL
    if _NULL_RE.match(val):
        return None

    # EMPTY_CLOB() / EMPTY_BLOB()
    if _EMPTY_LOB_RE.match(val):
        m = _EMPTY_LOB_RE.match(val)
        return b"" if m.group(1).upper() == "BLOB" else ""

    # HEXTORAW('...')
    m = _HEXTORAW_RE.match(val)
    if m:
        hex_str = m.group(1)
        return bytes.fromhex(hex_str)

    # TO_DATE('...','...')
    m = _TO_DATE_RE.match(val)
    if m:
        date_str, fmt_str = m.group(1), m.group(2)
        py_fmt = _oracle_fmt_to_python(fmt_str)
        try:
            return datetime.strptime(date_str, py_fmt)
        except ValueError as e:
            raise ParseError(
                f"Failed to parse TO_DATE('{date_str}', '{fmt_str}'): {e}"
            ) from e

    # TO_TIMESTAMP('...','...')
    m = _TO_TIMESTAMP_RE.match(val)
    if m:
        ts_str, fmt_str = m.group(1), m.group(2)
        py_fmt = _oracle_fmt_to_python(fmt_str)
        # Handle fractional seconds: Oracle may have more than 6 digits
        # Python %f only supports 6 digits, so truncate if needed
        if "%f" in py_fmt and "." in ts_str:
            base, frac = ts_str.rsplit(".", 1)
            frac = frac[:6].ljust(6, "0")
            ts_str = f"{base}.{frac}"
        try:
            return datetime.strptime(ts_str, py_fmt)
        except ValueError as e:
            raise ParseError(
                f"Failed to parse TO_TIMESTAMP('{ts_str}', '{fmt_str}'): {e}"
            ) from e

    # Numeric literal
    if _NUMERIC_RE.match(val):
        if "." in val:
            return float(val)
        return int(val)

    # Quoted string
    m = _QUOTED_RE.match(val)
    if m:
        # Unescape doubled single quotes
        return m.group(1).replace("''", "'")

    # Fallback: return as-is
    return val


def convert_row(columns: dict[str, str]) -> dict[str, Any]:
    """Convert all values in a column dict from raw strings to Python types.

    Args:
        columns: Dict of column_name -> raw_value_string.

    Returns:
        Dict of column_name -> converted Python value.
    """
    return {col: convert_value(val) for col, val in columns.items()}
