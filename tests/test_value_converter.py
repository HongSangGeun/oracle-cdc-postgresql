"""Unit tests for value converter."""

from datetime import datetime

import pytest

from oracle_cdc.errors import ParseError
from oracle_cdc.transform.value_converter import convert_value, convert_row


class TestConvertValue:
    def test_null(self):
        assert convert_value("NULL") is None
        assert convert_value("null") is None
        assert convert_value("  NULL  ") is None

    def test_none_input(self):
        assert convert_value(None) is None

    def test_integer(self):
        assert convert_value("42") == 42
        assert convert_value("-7") == -7
        assert convert_value("0") == 0

    def test_float(self):
        assert convert_value("3.14") == 3.14
        assert convert_value("-0.5") == -0.5

    def test_quoted_string(self):
        assert convert_value("'hello'") == "hello"
        assert convert_value("''") == ""

    def test_escaped_quotes(self):
        assert convert_value("'O''Brien'") == "O'Brien"
        assert convert_value("'it''s a ''test'''") == "it's a 'test'"

    def test_to_date(self):
        val = convert_value("TO_DATE('2024-01-15 10:30:00','YYYY-MM-DD HH24:MI:SS')")
        assert isinstance(val, datetime)
        assert val.year == 2024
        assert val.month == 1
        assert val.day == 15
        assert val.hour == 10
        assert val.minute == 30
        assert val.second == 0

    def test_to_timestamp(self):
        val = convert_value(
            "TO_TIMESTAMP('2024-01-15 10:30:00.123456','YYYY-MM-DD HH24:MI:SS.FF')"
        )
        assert isinstance(val, datetime)
        assert val.year == 2024
        assert val.microsecond == 123456

    def test_to_timestamp_short_frac(self):
        val = convert_value(
            "TO_TIMESTAMP('2024-01-15 10:30:00.12','YYYY-MM-DD HH24:MI:SS.FF')"
        )
        assert isinstance(val, datetime)
        assert val.microsecond == 120000

    def test_hextoraw(self):
        val = convert_value("HEXTORAW('DEADBEEF')")
        assert isinstance(val, bytes)
        assert val == bytes.fromhex("DEADBEEF")

    def test_hextoraw_empty(self):
        val = convert_value("HEXTORAW('')")
        assert val == b""

    def test_empty_clob(self):
        assert convert_value("EMPTY_CLOB()") == ""

    def test_empty_blob(self):
        assert convert_value("EMPTY_BLOB()") == b""

    def test_invalid_to_date(self):
        with pytest.raises(ParseError):
            convert_value("TO_DATE('not-a-date','YYYY-MM-DD')")

    def test_fallback_unrecognized(self):
        # Unrecognized patterns returned as-is
        assert convert_value("SOME_FUNC(123)") == "SOME_FUNC(123)"


class TestConvertRow:
    def test_mixed_values(self):
        row = {
            "ID": "42",
            "NAME": "'Alice'",
            "SALARY": "75000.50",
            "DEPT_ID": "NULL",
            "HIRE_DATE": "TO_DATE('2024-03-01 09:00:00','YYYY-MM-DD HH24:MI:SS')",
        }
        result = convert_row(row)

        assert result["ID"] == 42
        assert result["NAME"] == "Alice"
        assert result["SALARY"] == 75000.50
        assert result["DEPT_ID"] is None
        assert isinstance(result["HIRE_DATE"], datetime)

    def test_empty_row(self):
        assert convert_row({}) == {}
