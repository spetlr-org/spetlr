"""The configurator details for CREATE statements.
The fixture files are covered by test_characterization.py,
these tests cover the remaining clauses and the error handling."""

import unittest

from spetlr.configurator.sql.parse_sql import (
    parse_single_sql_statement,
    parse_sql_code_to_config,
)
from spetlr.exceptions.configurator_exceptions import (
    SpetlrConfiguratorInvalidSqlException,
)


def _details(sql: str) -> dict:
    return parse_sql_code_to_config("-- spetlr.configurator key: K\n" + sql)["K"]


class TestDdl(unittest.TestCase):
    def test_table_properties(self):
        details = _details(
            "CREATE TABLE t (a int) USING parquet "
            "TBLPROPERTIES ('delta.feature'=true, n=1, 'b'=false, my.key='v')"
        )
        self.assertEqual(details["format"], "parquet")
        self.assertEqual(
            details["tblproperties"],
            {"delta.feature": "true", "n": "1", "b": "false", "my.key": "v"},
        )

    def test_cluster_by_auto(self):
        self.assertEqual(
            _details("CREATE TABLE t (a int) CLUSTER BY AUTO")["cluster_by"], ["AUTO"]
        )

    def test_partition_columns_with_types(self):
        details = _details("CREATE TABLE t (a int) PARTITIONED BY (b string, a)")
        self.assertEqual(details["partitioned_by"], ["b", "a"])

    def test_table_without_columns(self):
        details = _details("CREATE TABLE t USING DELTA LOCATION '/Volumes/c/s/v/t'")
        self.assertEqual(
            details, {"name": "t", "format": "delta", "path": "/Volumes/c/s/v/t"}
        )

    def test_schema(self):
        details = _details(
            "CREATE SCHEMA IF NOT EXISTS `my_cat`.my_db{ID} COMMENT 'c' "
            "MANAGED LOCATION 'abfss://x/y' WITH DBPROPERTIES (a='1')"
        )
        self.assertEqual(
            details,
            {
                "name": "my_cat.my_db{ID}",
                "format": "db",
                "comment": "c",
                "path": "abfss://x/y",
                "dbproperties": {"a": "1"},
            },
        )

    def test_view(self):
        self.assertEqual(
            _details("CREATE VIEW {Db}.v{ID} AS SELECT * FROM {Db}.t"),
            {"name": "{Db}.v{ID}", "_is_view": True},
        )

    def test_volume(self):
        self.assertEqual(
            _details("CREATE EXTERNAL VOLUME c.s.v LOCATION 's3://x' COMMENT 'hi'"),
            {"name": "c.s.v", "comment": "hi"},
        )

    def test_raw_schema_keeps_strings_and_placeholders(self):
        details = _details(
            'CREATE TABLE t ({Other_schema}, `a col` int COMMENT "it\'s {{x}}")'
        )
        self.assertEqual(
            details["_raw_sql_schema"],
            "{Other_schema}, `a col` INT COMMENT 'it\\'s {{x}}'",
        )
        self.assertEqual(details["schema"], {"sql": details["_raw_sql_schema"]})

    def test_ctas_is_not_supported(self):
        with self.assertRaises(NotImplementedError):
            _details("CREATE TABLE t AS SELECT 1")

    def test_unparsable_create_with_key(self):
        with self.assertRaisesRegex(SpetlrConfiguratorInvalidSqlException, "{Db}"):
            _details("CREATE TABLE {Db}.t (a int")

    def test_unsupported_create_with_key(self):
        with self.assertRaises(SpetlrConfiguratorInvalidSqlException):
            _details("CREATE CATALOG c")

    def test_other_statements_are_ignored(self):
        self.assertEqual(_details("VACUUM t"), {})
        self.assertEqual(_details("OPTIMIZE t ZORDER BY (a)"), {})
        # statements without a key are only split, never parsed
        self.assertEqual(parse_sql_code_to_config("CREATE CATALOG c; GRANT x"), {})

    def test_magic_comment_values_keep_placeholders(self):
        details = parse_single_sql_statement(
            "-- spetlr.configurator path: /Volumes/{CAT}/s/v\nCREATE VOLUME s.v"
        )
        self.assertEqual(details, {"path": "/Volumes/{CAT}/s/v", "name": "s.v"})

    def test_single_statement_ignores_trailing_comments(self):
        details = parse_single_sql_statement(
            "-- spetlr.configurator key: K\nCREATE TABLE t (a int);\n-- the end\n"
        )
        self.assertEqual(details["name"], "t")
        with self.assertRaises(ValueError):
            parse_single_sql_statement("SELECT 1; SELECT 2;")
