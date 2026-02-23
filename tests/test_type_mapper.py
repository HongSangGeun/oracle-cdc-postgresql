"""Unit tests for Oracle to PostgreSQL type mapper."""

import pytest

from oracle_cdc.transform.type_mapper import map_oracle_type, get_type_map


class TestMapOracleType:
    # Numeric types
    def test_number_no_precision(self):
        assert map_oracle_type("NUMBER") == "NUMERIC"

    def test_number_precision_only(self):
        assert map_oracle_type("NUMBER(10)") == "NUMERIC(10)"

    def test_number_precision_and_scale(self):
        assert map_oracle_type("NUMBER(10,2)") == "NUMERIC(10,2)"

    def test_number_boolean(self):
        assert map_oracle_type("NUMBER(1)") == "BOOLEAN"

    def test_float(self):
        assert map_oracle_type("FLOAT") == "DOUBLE PRECISION"

    def test_float_with_precision(self):
        assert map_oracle_type("FLOAT(126)") == "DOUBLE PRECISION"

    def test_binary_float(self):
        assert map_oracle_type("BINARY_FLOAT") == "REAL"

    def test_binary_double(self):
        assert map_oracle_type("BINARY_DOUBLE") == "DOUBLE PRECISION"

    # String types
    def test_varchar2(self):
        assert map_oracle_type("VARCHAR2(100)") == "VARCHAR(100)"

    def test_varchar2_byte(self):
        assert map_oracle_type("VARCHAR2(100 BYTE)") == "VARCHAR(100)"

    def test_varchar2_char(self):
        assert map_oracle_type("VARCHAR2(100 CHAR)") == "VARCHAR(100)"

    def test_nvarchar2(self):
        assert map_oracle_type("NVARCHAR2(50)") == "VARCHAR(50)"

    def test_char(self):
        assert map_oracle_type("CHAR(10)") == "CHAR(10)"

    def test_nchar(self):
        assert map_oracle_type("NCHAR(5)") == "CHAR(5)"

    def test_clob(self):
        assert map_oracle_type("CLOB") == "TEXT"

    def test_nclob(self):
        assert map_oracle_type("NCLOB") == "TEXT"

    def test_long(self):
        assert map_oracle_type("LONG") == "TEXT"

    # Date/time types
    def test_date(self):
        assert map_oracle_type("DATE") == "TIMESTAMP"

    def test_timestamp(self):
        assert map_oracle_type("TIMESTAMP") == "TIMESTAMP"

    def test_timestamp_with_precision(self):
        assert map_oracle_type("TIMESTAMP(6)") == "TIMESTAMP(6)"

    def test_timestamp_with_tz(self):
        assert map_oracle_type("TIMESTAMP(6) WITH TIME ZONE") == "TIMESTAMPTZ"

    def test_timestamp_with_local_tz(self):
        assert map_oracle_type("TIMESTAMP(6) WITH LOCAL TIME ZONE") == "TIMESTAMPTZ"

    # Binary types
    def test_blob(self):
        assert map_oracle_type("BLOB") == "BYTEA"

    def test_raw(self):
        assert map_oracle_type("RAW(2000)") == "BYTEA"

    def test_long_raw(self):
        assert map_oracle_type("LONG RAW") == "BYTEA"

    # Other types
    def test_xmltype(self):
        assert map_oracle_type("XMLTYPE") == "XML"

    def test_rowid(self):
        assert map_oracle_type("ROWID") == "VARCHAR(18)"

    # Fallback
    def test_unknown_type(self):
        assert map_oracle_type("SDO_GEOMETRY") == "TEXT"

    # Case insensitivity
    def test_case_insensitive(self):
        assert map_oracle_type("number(10,2)") == "NUMERIC(10,2)"
        assert map_oracle_type("varchar2(100)") == "VARCHAR(100)"
        assert map_oracle_type("date") == "TIMESTAMP"

    # Whitespace handling
    def test_whitespace(self):
        assert map_oracle_type("  NUMBER(10)  ") == "NUMERIC(10)"


class TestGetTypeMap:
    def test_returns_dict(self):
        m = get_type_map()
        assert isinstance(m, dict)
        assert m["NUMBER"] == "NUMERIC"
        assert m["DATE"] == "TIMESTAMP"
        assert m["BLOB"] == "BYTEA"
