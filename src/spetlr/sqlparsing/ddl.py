"""Turn a CREATE statement into the configurator's details dict."""

import logging
import re
from contextlib import contextmanager
from typing import Dict, List, Optional

from sqlglot import exp
from sqlglot.errors import ParseError

from spetlr.exceptions.configurator_exceptions import (
    SpetlrConfiguratorInvalidSqlException,
)
from spetlr.sqlparsing.dialect import (
    DbPropertiesProperty,
    ManagedLocationProperty,
    SpetlrDatabricks,
)
from spetlr.sqlparsing.placeholders import MaskedSql
from spetlr.sqlparsing.split import SqlStatement

_DIALECT = SpetlrDatabricks()


@contextmanager
def _quiet_sqlglot():
    """sqlglot logs a warning for each statement it can only parse as an
    exp.Command. Those statements are reported as errors here instead."""
    logger = logging.getLogger("sqlglot")
    level = logger.level
    logger.setLevel(logging.ERROR)
    try:
        yield
    finally:
        logger.setLevel(level)


def parse_statement(
    statement: SqlStatement, masked: MaskedSql
) -> Optional[exp.Expression]:
    """Parse a single statement of masked sql into a sqlglot expression."""
    if not statement.has_code:
        return None
    original = masked.unmask(statement.sql).strip()
    try:
        with _quiet_sqlglot():
            expressions = _DIALECT.parse(statement.sql)
    except ParseError as e:
        raise SpetlrConfiguratorInvalidSqlException(
            f"Unable to parse the sql statement: {masked.unmask(str(e))}\n{original}"
        ) from e
    expressions = [e for e in expressions if e is not None]
    if len(expressions) != 1:
        raise SpetlrConfiguratorInvalidSqlException(
            f"Expected a single sql statement, got:\n{original}"
        )
    return expressions[0]


def extract_details(statement: SqlStatement, masked: MaskedSql) -> Dict:
    """Return the configurator details of a CREATE TABLE, SCHEMA, VIEW or VOLUME
    statement. Other statements give an empty dict."""
    parsed = parse_statement(statement, masked)

    if isinstance(parsed, exp.Command):
        if parsed.name.upper() == "CREATE":
            raise SpetlrConfiguratorInvalidSqlException(
                "This CREATE statement is not supported:\n"
                + masked.unmask(statement.sql).strip()
            )
        return {}

    if not isinstance(parsed, exp.Create):
        return {}

    return _CreateWalker(parsed, masked).details()


class _CreateWalker:
    def __init__(self, create: exp.Create, masked: MaskedSql):
        self.create = create
        self.masked = masked

    def details(self) -> Dict:
        kind = (self.create.kind or "").upper()
        if kind == "TABLE":
            return self._table()
        if kind in ("SCHEMA", "DATABASE"):
            return self._schema()
        if kind == "VIEW":
            return {"name": self._name(), "_is_view": True}
        if kind == "VOLUME":
            return self._volume()
        return {}

    # helpers

    def _text(self, e: exp.Expression) -> str:
        """The value of a literal, or the sql of any other expression,
        with the placeholders put back."""
        if isinstance(e, exp.Literal):
            value = e.this
        elif isinstance(e, exp.Boolean):
            value = "true" if e.this else "false"
        elif isinstance(e, (exp.Identifier, exp.Var, exp.Column)):
            value = e.name
        else:
            value = e.sql(dialect=_DIALECT)
        return self.masked.unmask(str(value))

    def _name(self) -> str:
        target = self.create.this
        if isinstance(target, exp.Schema):
            target = target.this
        return _unquote_name(self.masked.unmask(target.sql(dialect=_DIALECT)))

    def _properties(self) -> List[exp.Expression]:
        props = self.create.args.get("properties")
        return list(props.expressions) if props else []

    def _assignments(self, props: List[exp.Expression]) -> Dict[str, str]:
        return {self._text(p.this): self._text(p.args["value"]) for p in props}

    def _column_names(self, expressions: List[exp.Expression]) -> List[str]:
        return [
            self._text(e.this if isinstance(e, exp.ColumnDef) else e)
            for e in expressions
        ]

    # statement kinds

    def _table(self) -> Dict:
        if self.create.expression is not None:
            raise NotImplementedError("Select AS not currently supported")

        details = {"name": self._name(), "format": "delta"}

        target = self.create.this
        if isinstance(target, exp.Schema):
            schema = ", ".join(col.sql(dialect=_DIALECT) for col in target.expressions)
            schema = self.masked.unmask(schema)
            details["schema"] = {"sql": schema}
            details["_raw_sql_schema"] = schema

        tblproperties = {}
        for prop in self._properties():
            if isinstance(prop, exp.FileFormatProperty):
                details["format"] = self._text(prop.this).lower()
            elif isinstance(prop, exp.OptionsProperty):
                details["options"] = self._assignments(prop.expressions)
            elif isinstance(prop, exp.PartitionedByProperty):
                columns = prop.this
                if isinstance(columns, exp.Schema):
                    columns = columns.expressions
                else:
                    columns = [columns]
                details["partitioned_by"] = self._column_names(columns)
            elif isinstance(prop, exp.ClusterProperty):
                if prop.expressions:
                    details["cluster_by"] = self._column_names(prop.expressions)
                else:
                    # CLUSTER BY AUTO or CLUSTER BY NONE.
                    # sqlglot keeps the keyword as a plain string.
                    mode = prop.this
                    if isinstance(mode, exp.Expression):
                        mode = self._text(mode)
                    details["cluster_by"] = [str(mode).upper()]
            elif isinstance(prop, exp.ClusteredByProperty):
                details["clustered_by"] = self._clustered_by(prop)
            elif isinstance(prop, exp.LocationProperty):
                details["path"] = self._text(prop.this)
            elif isinstance(prop, exp.SchemaCommentProperty):
                details["comment"] = self._text(prop.this)
            elif type(prop) is exp.Property:
                # TBLPROPERTIES entries are bare properties
                tblproperties.update(self._assignments([prop]))
        if tblproperties:
            details["tblproperties"] = tblproperties

        return details

    def _clustered_by(self, prop: exp.ClusteredByProperty) -> Dict:
        clustered_by = {
            "cols": self._column_names(prop.expressions),
            "buckets": int(self._text(prop.args["buckets"])),
        }
        sorted_by = prop.args.get("sorted_by")
        if sorted_by:
            clustered_by["sorted_by"] = [
                dict(
                    name=self._text(order.this),
                    ordering="DESC" if order.args.get("desc") else "ASC",
                )
                for order in sorted_by
            ]
        return clustered_by

    def _schema(self) -> Dict:
        details = {"name": self._name(), "format": "db"}
        for prop in self._properties():
            if isinstance(prop, (exp.LocationProperty, ManagedLocationProperty)):
                details["path"] = self._text(prop.this)
            elif isinstance(prop, exp.SchemaCommentProperty):
                details["comment"] = self._text(prop.this)
            elif isinstance(prop, DbPropertiesProperty):
                details["dbproperties"] = self._assignments(prop.expressions)
        return details

    def _volume(self) -> Dict:
        details = {"name": self._name()}
        for prop in self._properties():
            if isinstance(prop, exp.SchemaCommentProperty):
                details["comment"] = self._text(prop.this)
        return details


# Spark allows querying files directly with names like delta.`/path/to/table`.
# In such names, the backticks around the path must be kept,
# even when the path is a single placeholder like delta.`{path}`.
_PATH_TABLE_FORMATS = {
    "delta",
    "parquet",
    "csv",
    "json",
    "orc",
    "avro",
    "text",
    "binaryfile",
}

# Other name parts only lose their backticks if they are still valid identifiers
# without them. Letters, digits and underscores are allowed, and so are braces,
# so that configurator placeholders like {DB} or tbl{ID} are unquoted.
_PLAIN_IDENTIFIER = re.compile(r"[A-Za-z0-9_{}]+")


def _split_name_parts(name: str):
    """Split a name on the dots that are not inside backticks."""
    parts = [""]
    quoted = False
    for char in name:
        if char == "`":
            quoted = not quoted
        if char == "." and not quoted:
            parts.append("")
        else:
            parts[-1] += char
    return parts


def _unquote_name(name: str) -> str:
    """Remove backtick quoting from a (possibly dotted) sql object name,
    e.g. `db`.`tbl` -> db.tbl.
    Path based names like delta.`/path/to/table` are returned unchanged,
    and so are the backticks of any other part that needs them."""
    parts = _split_name_parts(name)
    if len(parts) == 2 and parts[0].strip("`").lower() in _PATH_TABLE_FORMATS:
        return name
    return ".".join(_unquote_part(part) for part in parts)


def _unquote_part(part: str) -> str:
    if len(part) >= 2 and part[0] == part[-1] == "`":
        inner = part[1:-1]
        if _PLAIN_IDENTIFIER.fullmatch(inner):
            return inner
    return part
