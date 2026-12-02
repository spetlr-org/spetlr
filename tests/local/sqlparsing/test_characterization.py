"""Compare spetlr's sql parsing against a snapshot of its earlier behaviour.

characterization.json was generated with the sqlparse-based implementation,
for every .sql fixture under tests/ and for the cases in characterization_cases.py.
It can't be regenerated, since that implementation is gone.

Sql text is compared as a token stream: string literals must match exactly,
everything else is compared ignoring case, whitespace and comments.
Where the new implementation deliberately behaves differently,
the difference is listed in INTENDED_CHANGES.
"""

import json
import re
import unittest
from pathlib import Path

from sqlglot import TokenType
from sqlglot.dialects.databricks import Databricks
from sqlglot.errors import TokenError

from spetlr.configurator.sql.parse_sql import parse_sql_code_to_config
from spetlr.exceptions import SpetlrInvalidSqlException
from spetlr.schema_manager.spark_schema import get_schema
from spetlr.sql.SqlExecutor import SqlExecutor

_SNAPSHOT = Path(__file__).parent / "characterization.json"
_PLACEHOLDER = re.compile(r"(?<!\{)\{(\w+)\}(?!\})")
_STRING_TYPES = {TokenType.STRING, TokenType.RAW_STRING, TokenType.NATIONAL_STRING}

# Sql text keys in the configurator details.
_SQL_TEXT_KEYS = {"_raw_sql_schema"}


def _tokens(sql: str):
    """The token stream of some sql: exact for string literals,
    upper case for everything else. Comments and whitespace are dropped.
    Sql that can't be tokenized is compared as raw text."""
    try:
        tokens = Databricks().tokenize(sql)
    except TokenError:
        return sql
    return [
        (tk.text, True) if tk.token_type in _STRING_TYPES else (tk.text.upper(), False)
        for tk in tokens
    ]


def _intended_changes(case: str, expected: dict) -> dict:
    """Apply the deliberate behaviour changes to an old snapshot result."""
    config = expected["config"].get("ok")

    if case == "edge:semicolons_in_strings_and_comments":
        # The old parser did not unescape string literals.
        config["MySemiTable"]["comment"] = "it's; fine"

    if case == "tests/local/configurator/sql/test1.sql":
        # CREATE VOLUME is now understood.
        config["MyVolume"].update(
            name="{MySparkDb}.my_volume", comment="Dummy Database 1 volume"
        )

    return expected


# Cases where the new code raises instead of returning a result.
_INTENDED_ERRORS = {
    # sqlparse never failed on an unterminated string.
    # The sqlglot tokenizer does, and spetlr reports it.
    ("edge:unterminated_string", "statements"),
}


class TestCharacterization(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(_SNAPSHOT) as f:
            cls.snapshot = json.load(f)

    def assertSqlEqual(self, expected: str, actual: str, msg=None):
        self.assertEqual(
            _tokens(expected), _tokens(actual), msg or f"\n{expected!r}\n!=\n{actual!r}"
        )

    def assertConfigEqual(self, expected: dict, actual: dict):
        self.assertEqual(set(expected), set(actual))
        for key, exp_details in expected.items():
            act_details = actual[key]
            self.assertEqual(set(exp_details), set(act_details), key)
            for prop, exp_value in exp_details.items():
                act_value = act_details[prop]
                if prop in _SQL_TEXT_KEYS:
                    self.assertSqlEqual(exp_value, act_value)
                elif prop == "schema":
                    self.assertSqlEqual(exp_value["sql"], act_value["sql"])
                else:
                    self.assertEqual(exp_value, act_value, f"{key}.{prop}")

    def test_snapshot(self):
        for case, expected in self.snapshot.items():
            with self.subTest(case=case):
                expected = _intended_changes(case, json.loads(json.dumps(expected)))
                sql = expected["sql"]

                # configurator details
                if "error" in expected["config"]:
                    with self.assertRaises(Exception) as cm:
                        parse_sql_code_to_config(sql)
                    self.assertEqual(
                        type(cm.exception).__name__, expected["config"]["error"]
                    )
                else:
                    self.assertConfigEqual(
                        expected["config"]["ok"], parse_sql_code_to_config(sql)
                    )

                # statement splitting
                executor = SqlExecutor()
                if (case, "statements") in _INTENDED_ERRORS:
                    with self.assertRaises(SpetlrInvalidSqlException):
                        list(
                            executor.chop_and_substitute(
                                sql, replacements=expected["replacements"]
                            )
                        )
                else:
                    statements = list(
                        executor.chop_and_substitute(
                            sql, replacements=expected["replacements"]
                        )
                    )
                    self.assertEqual(len(expected["statements"]["ok"]), len(statements))
                    for exp_stmt, act_stmt in zip(
                        expected["statements"]["ok"], statements
                    ):
                        self.assertSqlEqual(exp_stmt, act_stmt)

                # schemas
                for key, exp_schema in expected["schemas"].items():
                    schema_sql = parse_sql_code_to_config(sql)[key]["schema"]["sql"]
                    self.assertEqual(
                        exp_schema["ok"], get_schema(schema_sql).jsonValue()
                    )


if __name__ == "__main__":
    unittest.main()
