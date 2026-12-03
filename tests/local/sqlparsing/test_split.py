import unittest

from spetlr.exceptions import SpetlrInvalidSqlException
from spetlr.exceptions.configurator_exceptions import (
    SpetlrConfiguratorInvalidSqlException,
)
from spetlr.sqlparsing.placeholders import mask
from spetlr.sqlparsing.split import split_statements


class TestPlaceholders(unittest.TestCase):
    def test_mask_and_unmask(self):
        sql = "CREATE TABLE {Db}.t{ID} ({Other_schema}, a int) LOCATION '/{Db}/x'"
        masked = mask(sql)
        self.assertNotIn("{", masked.sql)
        # the same placeholder gets the same sentinel
        self.assertEqual(masked.sql.count("__spetlr_ph_0__"), 2)
        self.assertEqual(masked.unmask(masked.sql), sql)

    def test_escaped_braces_are_kept(self):
        masked = mask("SELECT '{{literal}}', {real}")
        self.assertIn("{{literal}}", masked.sql)
        self.assertNotIn("{real}", masked.sql)
        self.assertEqual(masked.unmask(masked.sql), "SELECT '{{literal}}', {real}")

    def test_many_placeholders_unmask_exactly(self):
        sql = ", ".join(f"{{p{i}}}" for i in range(12))
        masked = mask(sql)
        self.assertEqual(masked.unmask(masked.sql), sql)

    def test_reserved_prefix_is_rejected(self):
        with self.assertRaises(SpetlrConfiguratorInvalidSqlException):
            mask("SELECT __spetlr_ph_0__")


class TestSplit(unittest.TestCase):
    def test_slices_are_unchanged(self):
        sql = "SELECT 1;\n-- c\nSELECT ';'; /* x */\nSELECT 3"
        statements = split_statements(sql)
        self.assertEqual("".join(s.sql for s in statements), sql)
        self.assertEqual(
            [s.sql for s in statements],
            ["SELECT 1;", "\n-- c\nSELECT ';';", " /* x */\nSELECT 3"],
        )

    def test_comment_only_statements(self):
        statements = split_statements("-- a\n-- b\n;\nSELECT 1;\n-- trailing\n")
        self.assertEqual(len(statements), 3)
        self.assertFalse(statements[0].has_code)
        self.assertEqual([c.text for c in statements[0].comments], [" a", " b"])
        self.assertTrue(statements[1].has_code)
        self.assertFalse(statements[2].has_code)

    def test_whitespace_after_last_semicolon_is_dropped(self):
        self.assertEqual(len(split_statements("SELECT 1;\n\n  ")), 1)
        self.assertEqual(split_statements(""), [])

    def test_comments_belong_to_the_statement_they_are_in(self):
        # sqlglot attaches these comments to the previous semicolon,
        # but they belong to the alias statement.
        statements = split_statements(
            "SELECT 1;\n-- spetlr.configurator key: A\n"
            "-- spetlr.configurator alias: B\n;"
        )
        self.assertEqual(
            [c.text for c in statements[1].comments],
            [" spetlr.configurator key: A", " spetlr.configurator alias: B"],
        )
        self.assertEqual(statements[0].comments, [])

    def test_comment_positions(self):
        (statement,) = split_statements("-- a\nCREATE TABLE t -- b\n(x /* c */ int)")
        self.assertEqual(
            [(c.text, c.is_line_comment, c.tokens_before) for c in statement.comments],
            [(" a", True, 0), (" b", True, 3), (" c ", False, 5)],
        )

    def test_unterminated_string(self):
        with self.assertRaises(SpetlrInvalidSqlException):
            split_statements("SELECT 'oops;")

    def test_cell_separator(self):
        # after a semicolon, or before the first code, the separator is a comment
        split_statements("-- COMMAND ----------\nSELECT 1;\n-- COMMAND ----------\n")
        # between code, it was meant to end a statement
        with self.assertRaisesRegex(SpetlrInvalidSqlException, "semicolon"):
            split_statements("SELECT 1\n-- COMMAND ----------\nSELECT 2")
