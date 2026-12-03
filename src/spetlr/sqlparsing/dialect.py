"""The Databricks dialect of sqlglot, extended with DDL that it doesn't parse yet.

sqlglot parses these statements only as an opaque exp.Command:
- CREATE SCHEMA ... WITH DBPROPERTIES (k = v, ...)
- CREATE SCHEMA ... MANAGED LOCATION 'path'
- CREATE [EXTERNAL] VOLUME [IF NOT EXISTS] name [LOCATION ...] [COMMENT ...]

The gaps are described, for reporting upstream, in
developer_docs/sqlglot-upstream-changes.md. Remove each override here once
a released sqlglot version supports it.

This module uses private sqlglot parser methods, which is why sqlglot is
pinned to an exact version. The tests in tests/local/sqlparsing cover each
extension, so run them whenever the pin is bumped.
"""

from sqlglot import exp
from sqlglot.dialects.databricks import Databricks
from sqlglot.generators.databricks import DatabricksGenerator
from sqlglot.parsers.databricks import DatabricksParser


class DbPropertiesProperty(exp.Property):
    arg_types = {"expressions": True}


class ManagedLocationProperty(exp.Property):
    arg_types = {"this": True}


class SpetlrDatabricksParser(DatabricksParser):
    PROPERTY_PARSERS = {
        **DatabricksParser.PROPERTY_PARSERS,
        "MANAGED": lambda self: self._parse_managed_location(),
        "DBPROPERTIES": lambda self: self._parse_dbproperties(),
    }

    def _parse_managed_location(self):
        if not self._match_text_seq("LOCATION"):
            self._retreat(self._index - 1)
            return None
        return self._parse_property_assignment(ManagedLocationProperty)

    def _parse_dbproperties(self):
        return self.expression(
            DbPropertiesProperty(expressions=self._parse_wrapped_properties())
        )

    def _parse_with_property(self):
        if self._match_text_seq("DBPROPERTIES"):
            return self._parse_dbproperties()
        return super()._parse_with_property()

    def _parse_create(self):
        start = self._prev
        index = self._index
        external = self._match_text_seq("EXTERNAL")
        if not self._match_text_seq("VOLUME"):
            self._retreat(index)
            return super()._parse_create()
        exists = self._parse_exists(not_=True)
        this = self._parse_table_parts()
        props = self._parse_properties() or exp.Properties(expressions=[])
        if external:
            props.set("expressions", [exp.ExternalProperty(), *props.expressions])
        if self._curr:
            return self._parse_as_command(start)
        return self.expression(
            exp.Create(
                this=this,
                kind="VOLUME",
                exists=exists,
                properties=props if props.expressions else None,
            )
        )


class SpetlrDatabricksGenerator(DatabricksGenerator):
    TRANSFORMS = {
        **DatabricksGenerator.TRANSFORMS,
        DbPropertiesProperty: lambda self, e: (
            f"WITH DBPROPERTIES {self.wrap(self.expressions(e, flat=True))}"
        ),
        ManagedLocationProperty: lambda self, e: (
            f"MANAGED LOCATION {self.sql(e, 'this')}"
        ),
    }
    PROPERTIES_LOCATION = {
        **DatabricksGenerator.PROPERTIES_LOCATION,
        DbPropertiesProperty: exp.Properties.Location.POST_SCHEMA,
        ManagedLocationProperty: exp.Properties.Location.POST_SCHEMA,
    }


class SpetlrDatabricks(Databricks):
    Parser = SpetlrDatabricksParser
    Generator = SpetlrDatabricksGenerator
