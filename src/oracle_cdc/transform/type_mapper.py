"""Oracle → PostgreSQL 데이터 타입 매핑.

Oracle 컬럼의 데이터 타입 문자열(예: "NUMBER(10,2)", "VARCHAR2(100 BYTE)")을
대응하는 PostgreSQL 타입 문자열(예: "NUMERIC(10,2)", "VARCHAR(100)")로 변환합니다.

매핑 전략:
    정규식 패턴 목록(_TYPE_MAP)을 순서대로 시도하여 첫 매칭을 사용합니다.
    매칭되지 않는 타입은 안전한 기본값 "TEXT"로 매핑됩니다.

주요 타입 매핑:
    NUMBER(1) → BOOLEAN (부울 플래그로 사용되는 경우)
    NUMBER(p) → NUMERIC(p)
    NUMBER(p,s) → NUMERIC(p,s)
    NUMBER → NUMERIC (정밀도 미지정)
    VARCHAR2(n) → VARCHAR(n) (BYTE/CHAR 한정자 무시)
    DATE → TIMESTAMP (Oracle DATE는 시분초 포함이므로 TIMESTAMP으로 매핑)
    CLOB/NCLOB → TEXT
    BLOB/RAW → BYTEA
    TIMESTAMP WITH TIME ZONE → TIMESTAMPTZ

사용처:
    현재는 PostgreSQL 대상 테이블 생성 시 타입 참조용으로 사용됩니다.
    런타임 CDC 파이프라인에서는 SQL_REDO의 값이 문자열이므로
    value_converter.py가 실제 변환을 담당합니다.

함수:
    map_oracle_type(oracle_type) → pg_type: 단일 타입 문자열 변환.
    get_type_map() → dict: 주요 타입의 간략 매핑 딕셔너리 반환.
"""

from __future__ import annotations

import re

# ============================================================================
# Oracle 타입 패턴 → PostgreSQL 타입 매핑 테이블
# ============================================================================
# (컴파일된 정규식, PostgreSQL 타입 템플릿) 쌍의 리스트.
# 패턴은 순서대로 시도되며, 첫 매칭이 사용됩니다 (순서 중요!).
# 템플릿의 {0}, {1}은 정규식 캡처 그룹에서 추출한 숫자 값으로 치환됩니다.
_TYPE_MAP: list[tuple[re.Pattern, str]] = [
    # Numeric types
    (re.compile(r"^NUMBER\(1\)$", re.I), "BOOLEAN"),
    (re.compile(r"^NUMBER\((\d+)\)$", re.I), "NUMERIC({0})"),
    (re.compile(r"^NUMBER\((\d+),(\d+)\)$", re.I), "NUMERIC({0},{1})"),
    (re.compile(r"^NUMBER$", re.I), "NUMERIC"),
    (re.compile(r"^FLOAT(\(\d+\))?$", re.I), "DOUBLE PRECISION"),
    (re.compile(r"^BINARY_FLOAT$", re.I), "REAL"),
    (re.compile(r"^BINARY_DOUBLE$", re.I), "DOUBLE PRECISION"),
    # String types
    (re.compile(r"^VARCHAR2\((\d+)( BYTE| CHAR)?\)$", re.I), "VARCHAR({0})"),
    (re.compile(r"^NVARCHAR2\((\d+)\)$", re.I), "VARCHAR({0})"),
    (re.compile(r"^CHAR\((\d+)( BYTE| CHAR)?\)$", re.I), "CHAR({0})"),
    (re.compile(r"^NCHAR\((\d+)\)$", re.I), "CHAR({0})"),
    (re.compile(r"^CLOB$", re.I), "TEXT"),
    (re.compile(r"^NCLOB$", re.I), "TEXT"),
    (re.compile(r"^LONG$", re.I), "TEXT"),
    # Date/Time types
    (re.compile(r"^DATE$", re.I), "TIMESTAMP"),
    (re.compile(r"^TIMESTAMP\((\d+)\)$", re.I), "TIMESTAMP({0})"),
    (re.compile(r"^TIMESTAMP$", re.I), "TIMESTAMP"),
    (
        re.compile(r"^TIMESTAMP\((\d+)\)\s+WITH\s+TIME\s+ZONE$", re.I),
        "TIMESTAMPTZ",
    ),
    (
        re.compile(r"^TIMESTAMP\((\d+)\)\s+WITH\s+LOCAL\s+TIME\s+ZONE$", re.I),
        "TIMESTAMPTZ",
    ),
    (
        re.compile(r"^INTERVAL\s+YEAR.*TO\s+MONTH$", re.I),
        "INTERVAL",
    ),
    (
        re.compile(r"^INTERVAL\s+DAY.*TO\s+SECOND.*$", re.I),
        "INTERVAL",
    ),
    # Binary types
    (re.compile(r"^BLOB$", re.I), "BYTEA"),
    (re.compile(r"^RAW\((\d+)\)$", re.I), "BYTEA"),
    (re.compile(r"^LONG\s+RAW$", re.I), "BYTEA"),
    # Other
    (re.compile(r"^XMLTYPE$", re.I), "XML"),
    (re.compile(r"^ROWID$", re.I), "VARCHAR(18)"),
    (re.compile(r"^UROWID(\(\d+\))?$", re.I), "VARCHAR(4000)"),
]


def map_oracle_type(oracle_type: str) -> str:
    """Oracle 데이터 타입 문자열을 PostgreSQL 타입으로 변환합니다.

    _TYPE_MAP의 정규식 패턴을 순서대로 시도하여 첫 매칭을 사용합니다.
    매칭되지 않으면 "TEXT"를 반환합니다 (안전한 기본값).

    대소문자를 무시하며(re.I), 양쪽 공백을 제거한 후 매칭합니다.

    Args:
        oracle_type: Oracle 데이터 타입 문자열.
            예: "NUMBER(10,2)", "VARCHAR2(100 BYTE)", "DATE", "TIMESTAMP(6) WITH TIME ZONE"

    Returns:
        PostgreSQL 타입 문자열.
            예: "NUMERIC(10,2)", "VARCHAR(100)", "TIMESTAMP", "TIMESTAMPTZ"
    """
    oracle_type = oracle_type.strip()

    for pattern, pg_template in _TYPE_MAP:
        m = pattern.match(oracle_type)
        if m:
            groups = m.groups()
            # Filter out None groups (optional captures like BYTE/CHAR)
            numeric_groups = [g for g in groups if g is not None and g.strip().isdigit()]
            return pg_template.format(*numeric_groups)

    # Fallback: return TEXT for unknown types
    return "TEXT"


def get_type_map() -> dict[str, str]:
    """주요 Oracle → PostgreSQL 타입의 간략 매핑 딕셔너리를 반환합니다.

    정밀도/길이 없이 기본 타입명만 매핑한 참고용 딕셔너리입니다.
    실제 변환에는 map_oracle_type()을 사용하세요.

    Returns:
        {"NUMBER": "NUMERIC", "VARCHAR2": "VARCHAR", ...} 형태의 딕셔너리.
    """
    return {
        "NUMBER": "NUMERIC",
        "VARCHAR2": "VARCHAR",
        "NVARCHAR2": "VARCHAR",
        "CHAR": "CHAR",
        "NCHAR": "CHAR",
        "DATE": "TIMESTAMP",
        "TIMESTAMP": "TIMESTAMP",
        "CLOB": "TEXT",
        "NCLOB": "TEXT",
        "BLOB": "BYTEA",
        "RAW": "BYTEA",
        "FLOAT": "DOUBLE PRECISION",
        "BINARY_FLOAT": "REAL",
        "BINARY_DOUBLE": "DOUBLE PRECISION",
        "LONG": "TEXT",
        "LONG RAW": "BYTEA",
        "XMLTYPE": "XML",
    }
