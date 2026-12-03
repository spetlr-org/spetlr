"""Each extension of the sqlglot Databricks dialect.

These use private sqlglot parser methods, so run them whenever the sqlglot
pin in pyproject.toml is bumped. When a test here starts failing because
sqlglot now parses the syntax itself, remove the extension from dialect.py."""

import unittest

import sqlglot
from sqlglot import exp

from spetlr.sqlparsing.dialect import (
    DbPropertiesProperty,
    ManagedLocationProperty,
    SpetlrDatabricks,
)


def _parse(sql: str) -> exp.Expression:
    return sqlglot.parse_one(sql, dialect=SpetlrDatabricks)


def _property_types(create: exp.Create):
    return [type(p) for p in create.args["properties"].expressions]


class TestDialect(unittest.TestCase):
    def assertRoundTrip(self, sql: str):
        self.assertEqual(sql, _parse(sql).sql(dialect=SpetlrDatabricks))

    def test_dbproperties(self):
        create = _parse("CREATE SCHEMA s WITH DBPROPERTIES ('a'='b', 'c.d'='e')")
        self.assertIsInstance(create, exp.Create)
        self.assertEqual(_property_types(create), [DbPropertiesProperty])
        self.assertRoundTrip("CREATE SCHEMA s WITH DBPROPERTIES ('a'='b', 'c.d'='e')")

    def test_dbproperties_with_other_clauses(self):
        create = _parse(
            "CREATE DATABASE IF NOT EXISTS s COMMENT 'hi' LOCATION '/l' "
            'WITH DBPROPERTIES ("a"="b")'
        )
        self.assertEqual(create.kind, "DATABASE")
        self.assertEqual(
            _property_types(create),
            [exp.SchemaCommentProperty, exp.LocationProperty, DbPropertiesProperty],
        )

    def test_managed_location(self):
        create = _parse("CREATE SCHEMA s COMMENT 'x' MANAGED LOCATION 's3://x'")
        self.assertEqual(
            _property_types(create),
            [exp.SchemaCommentProperty, ManagedLocationProperty],
        )
        self.assertRoundTrip("CREATE SCHEMA s COMMENT 'x' MANAGED LOCATION 's3://x'")

    def test_volume(self):
        create = _parse("CREATE VOLUME IF NOT EXISTS c.s.v COMMENT 'x'")
        self.assertIsInstance(create, exp.Create)
        self.assertEqual(create.kind, "VOLUME")
        self.assertEqual(create.this.sql(), "c.s.v")
        self.assertRoundTrip("CREATE VOLUME IF NOT EXISTS c.s.v COMMENT 'x'")

    def test_external_volume(self):
        create = _parse("CREATE EXTERNAL VOLUME s.v LOCATION 's3://b/p' COMMENT 'c'")
        self.assertEqual(create.kind, "VOLUME")
        self.assertEqual(
            _property_types(create),
            [exp.ExternalProperty, exp.LocationProperty, exp.SchemaCommentProperty],
        )

    def test_unknown_volume_syntax_falls_back_to_command(self):
        self.assertIsInstance(_parse("CREATE VOLUME s.v BOGUS STUFF"), exp.Command)

    def test_keywords_still_work_as_names(self):
        self.assertIsInstance(_parse("SELECT managed, volume FROM t"), exp.Select)
        create = _parse("CREATE TABLE volume (managed INT)")
        self.assertEqual(create.kind, "TABLE")
        self.assertEqual(create.this.this.name, "volume")
