"""Unit tests for SQL_REDO parser."""

import pytest

from oracle_cdc.models import OperationType
from oracle_cdc.parser.sql_redo_parser import parse_sql_redo
from oracle_cdc.errors import ParseError


class TestParseInsert:
    def test_simple_insert(self):
        sql = '''INSERT INTO "HR"."EMPLOYEES"("ID","NAME","SALARY") VALUES (1,'John',50000);'''
        event = parse_sql_redo(sql, scn=100)

        assert event.operation == OperationType.INSERT
        assert event.owner == "HR"
        assert event.table_name == "EMPLOYEES"
        assert event.columns == {"ID": "1", "NAME": "'John'", "SALARY": "50000"}
        assert event.scn == 100

    def test_insert_with_null(self):
        sql = '''INSERT INTO "HR"."EMPLOYEES"("ID","NAME","DEPT_ID") VALUES (2,'Jane',NULL);'''
        event = parse_sql_redo(sql, scn=101)

        assert event.columns["DEPT_ID"] == "NULL"

    def test_insert_with_to_date(self):
        sql = (
            '''INSERT INTO "HR"."EMPLOYEES"("ID","HIRE_DATE") '''
            '''VALUES (3,TO_DATE('2024-01-15 10:30:00','YYYY-MM-DD HH24:MI:SS'));'''
        )
        event = parse_sql_redo(sql, scn=102)

        assert event.columns["ID"] == "3"
        assert "TO_DATE" in event.columns["HIRE_DATE"]

    def test_insert_with_quoted_string_containing_comma(self):
        sql = '''INSERT INTO "HR"."EMPLOYEES"("ID","NAME") VALUES (4,'Doe, John');'''
        event = parse_sql_redo(sql, scn=103)

        assert event.columns["NAME"] == "'Doe, John'"

    def test_insert_with_empty_string(self):
        sql = '''INSERT INTO "HR"."EMPLOYEES"("ID","NAME") VALUES (5,'');'''
        event = parse_sql_redo(sql, scn=104)

        assert event.columns["NAME"] == "''"

    def test_insert_with_hextoraw(self):
        sql = '''INSERT INTO "HR"."DATA"("ID","BIN_COL") VALUES (1,HEXTORAW('DEADBEEF'));'''
        event = parse_sql_redo(sql, scn=105)

        assert "HEXTORAW" in event.columns["BIN_COL"]

    def test_insert_with_escaped_quote(self):
        sql = '''INSERT INTO "HR"."EMPLOYEES"("ID","NAME") VALUES (6,'O''Brien');'''
        event = parse_sql_redo(sql, scn=106)

        assert event.columns["NAME"] == "'O''Brien'"


class TestParseUpdate:
    def test_simple_update(self):
        sql = '''UPDATE "HR"."EMPLOYEES" SET "NAME" = 'Jane', "SALARY" = 60000 WHERE "ID" = 1;'''
        event = parse_sql_redo(sql, scn=200)

        assert event.operation == OperationType.UPDATE
        assert event.owner == "HR"
        assert event.table_name == "EMPLOYEES"
        assert event.columns == {"NAME": "'Jane'", "SALARY": "60000"}
        assert event.old_columns == {"ID": "1"}

    def test_update_with_null(self):
        sql = '''UPDATE "HR"."EMPLOYEES" SET "DEPT_ID" = NULL WHERE "ID" = 2 AND "NAME" = 'Jane';'''
        event = parse_sql_redo(sql, scn=201)

        assert event.columns == {"DEPT_ID": "NULL"}
        assert event.old_columns == {"ID": "2", "NAME": "'Jane'"}

    def test_update_with_to_timestamp(self):
        sql = (
            '''UPDATE "HR"."EMPLOYEES" SET "MODIFIED" = '''
            '''TO_TIMESTAMP('2024-01-15 10:30:00.123456','YYYY-MM-DD HH24:MI:SS.FF') '''
            '''WHERE "ID" = 1;'''
        )
        event = parse_sql_redo(sql, scn=202)

        assert "TO_TIMESTAMP" in event.columns["MODIFIED"]

    def test_update_where_is_null(self):
        sql = '''UPDATE "HR"."EMPLOYEES" SET "NAME" = 'Test' WHERE "ID" = 1 AND "DEPT_ID" IS NULL;'''
        event = parse_sql_redo(sql, scn=203)

        assert event.old_columns["DEPT_ID"] == "NULL"


class TestParseDelete:
    def test_simple_delete(self):
        sql = '''DELETE FROM "HR"."EMPLOYEES" WHERE "ID" = 1 AND "NAME" = 'John';'''
        event = parse_sql_redo(sql, scn=300)

        assert event.operation == OperationType.DELETE
        assert event.owner == "HR"
        assert event.table_name == "EMPLOYEES"
        assert event.columns == {}
        assert event.old_columns == {"ID": "1", "NAME": "'John'"}

    def test_delete_single_pk(self):
        sql = '''DELETE FROM "HR"."DEPARTMENTS" WHERE "DEPT_ID" = 10;'''
        event = parse_sql_redo(sql, scn=301)

        assert event.old_columns == {"DEPT_ID": "10"}


class TestParseErrors:
    def test_unsupported_ddl(self):
        with pytest.raises(ParseError):
            parse_sql_redo("CREATE TABLE foo (id INT);", scn=0)

    def test_empty_string(self):
        with pytest.raises(ParseError):
            parse_sql_redo("", scn=0)

    def test_garbage(self):
        with pytest.raises(ParseError):
            parse_sql_redo("not a valid sql redo string", scn=0)


class TestMetadata:
    def test_metadata_passed_through(self):
        sql = '''INSERT INTO "HR"."T"("ID") VALUES (1);'''
        event = parse_sql_redo(
            sql, scn=999, timestamp="2024-01-01 00:00:00",
            xid="ABC123", rs_id="RS001", ssn=42, row_id="AAAR"
        )

        assert event.scn == 999
        assert event.timestamp == "2024-01-01 00:00:00"
        assert event.xid == "ABC123"
        assert event.rs_id == "RS001"
        assert event.ssn == 42
        assert event.row_id == "AAAR"
