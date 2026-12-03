import unittest
from unittest.mock import patch

from spetlr.exceptions import SpetlrInvalidSqlException
from spetlr.sql import SqlExecutor

from tests.local.sql import sql


class TestSqlExecutor(unittest.TestCase):
    def test_01_standard_splitting(self):
        s = SqlExecutor(sql)
        statements = list(s.get_statements("*"))
        self.assertEqual(len(statements), 3)

    def test_04_file_by_name(self):
        s = SqlExecutor(sql)
        statements = list(s.get_statements("test1"))
        self.assertEqual(len(statements), 3)

    def test_05_file_not_found(self):
        with self.assertRaises(ValueError):
            s = SqlExecutor(sql)
            list(s.get_statements("unknown"))

    def test_06_file_not_found_and_ignore_empty_folder(self):
        s = SqlExecutor(sql, ignore_empty_folder=True)
        statements = list(s.get_statements("unknown"))
        self.assertEqual(len(statements), 0)

    def test_07_only_semicolons_split(self):
        statements = list(
            SqlExecutor().chop_and_substitute(
                "SELECT 'a;b', `c;d` -- e;f\n/* g; */;\n-- only a comment;\n;\nSELECT 2"
            )
        )
        self.assertEqual(
            statements,
            ["SELECT 'a;b', `c;d` -- e;f\n/* g; */;", "\nSELECT 2"],
        )

    def test_08_cell_separator_is_a_comment(self):
        # A separator after a semicolon is fine.
        statements = list(
            SqlExecutor().chop_and_substitute(
                "SELECT 1;\n-- COMMAND ----------\nSELECT 2;"
            )
        )
        self.assertEqual(len(statements), 2)

        # A separator that was meant to end a statement is pointed out.
        with self.assertRaisesRegex(SpetlrInvalidSqlException, "Add a semicolon"):
            list(
                SqlExecutor().chop_and_substitute(
                    "SELECT 1\n-- COMMAND ----------\nSELECT 2;"
                )
            )

    def test_09_invalid_sql_names_the_file(self):
        s = SqlExecutor(sql)
        with patch.object(
            SqlExecutor,
            "_get_raw_files",
            return_value=[("broken.sql", "SELECT 1;\nSELECT 'unterminated;")],
        ):
            with self.assertRaisesRegex(SpetlrInvalidSqlException, "broken.sql"):
                list(s.get_statements("*"))
