# sqlglot: Databricks DDL gaps and proposed changes

**Status:** Draft, not yet reported upstream
**Date:** 2026-12-02
**Checked against:** sqlglot 30.37.0, `read="databricks"`
**Upstream:** https://github.com/tobymao/sqlglot

This document is self-contained so it can be moved to a sqlglot fork or pasted
into issues. It lists Databricks DDL that sqlglot doesn't parse
into a typed AST. For each gap it gives a reproduction, the expected result, a
reference to the official syntax, and a sketch of the implementation that has
been tested in a dialect subclass.

Every gap is justified by the current Databricks SQL reference (Unity Catalog).
Databricks is retiring the Hive metastore, so these issues deliberately don't
rely on Hive syntax. The changes belong in the Databricks dialect (`DatabricksParser`
/ `DatabricksGenerator`), and that's what the sketches target.

## Before you open a PR

sqlglot's README (as of 30.x) says:

> SQLGlot now accepts pull requests only from maintainers. [...] You can still
> contribute by opening an issue to report a bug or request a feature.

So the practical route is:

1. Open **one issue per gap** below, using the "Issue text" in each section.
   Keep them short and include the repro, as the contribution guide asks.
2. If the maintainers invite a PR, or the policy changes, use the
   "Implementation sketch" and "Tests" parts.
3. Until then, a downstream project can ship the same code as a dialect subclass
   (see [Appendix: dialect subclass](#appendix-dialect-subclass)).

## Background: what goes wrong

When `_parse_create` can't make sense of a `CREATE` statement, it falls back to
`exp.Command`, keeps the statement as opaque text, and logs a warning:

```
'CREATE SCHEMA s WITH DBPROPERTIES ('a'='b')' contains unsupported syntax.
Falling back to parsing as a 'Command'.
```

The SQL still round-trips, but tools that read the AST (lineage, catalog
extraction, configuration tools) lose the schema/volume name and all its
properties.

## Summary

| # | Syntax | Dialects | Today | Priority |
|---|---|---|---|---|
| 1 | `CREATE SCHEMA … WITH DBPROPERTIES (k = v, …)` | Databricks | `exp.Command` | High |
| 2 | `CREATE SCHEMA … MANAGED LOCATION 'path'` | Databricks | `exp.Command` | High |
| 3 | `CREATE [EXTERNAL] VOLUME [IF NOT EXISTS] name [LOCATION …] [COMMENT …]` | Databricks | `exp.Command` | High |
| 4 | `CREATE TABLE t DEEP CLONE s` | Databricks | `exp.Command` (`SHALLOW CLONE` works) | Medium |
| 5 | `ALTER SCHEMA s SET DBPROPERTIES (…)` | Databricks | `exp.Command` | Low |
| 6 | `CREATE CATALOG [IF NOT EXISTS] c [MANAGED LOCATION …] [COMMENT …]` | Databricks | `exp.Command` | Low |

Out of scope: `VACUUM`, `MSCK REPAIR TABLE`, `CREATE TABLE … DEFAULT COLLATION`,
column `MASK` / `WITH ROW FILTER`. These also fall back or fail, but nobody has
asked for them yet. They're listed at the end for completeness.

---

## 1. `WITH DBPROPERTIES` on `CREATE SCHEMA` / `CREATE DATABASE`

**Reference:** https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-schema

```
CREATE { DATABASE | SCHEMA } [ IF NOT EXISTS ] name
    [ COMMENT comment ]
    [ LOCATION path ]
    [ WITH DBPROPERTIES ( property_name = property_value [ , ... ] ) ]
```

**Repro**

```python
import sqlglot

sqlglot.parse_one(
    "CREATE SCHEMA s COMMENT 'c' LOCATION '/l' WITH DBPROPERTIES ('a'='b')",
    read="databricks",
)  # Command
```

**Expected:** `exp.Create(kind="SCHEMA")`, with `SchemaCommentProperty`,
`LocationProperty` and a new property node that holds the key/value pairs.
It should round-trip unchanged. `DATABASE` is a documented synonym for `SCHEMA`
in Databricks, and it should behave the same way.

**Issue text**

> **Title:** Databricks: `CREATE SCHEMA … WITH DBPROPERTIES (…)` falls back to Command
>
> `sqlglot.parse_one("CREATE SCHEMA s WITH DBPROPERTIES ('a'='b')", read="databricks")`
> returns `exp.Command`. `WITH DBPROPERTIES` is part of Databricks
> `CREATE SCHEMA` (link above). Expected an `exp.Create` with the properties
> available in the AST, round-tripping as
> `CREATE SCHEMA s WITH DBPROPERTIES ('a'='b')`. Tested on 30.37.0.

**Implementation sketch**

- `sqlglot/expressions/properties.py`: add
  ```python
  class DbPropertiesProperty(Property):
      arg_types = {"expressions": True}
  ```
  (Alternatively, follow the `SerdeProperties(expressions, with_)` pattern.)
- `sqlglot/parsers/databricks.py` (`DatabricksParser`):
  - in `PROPERTY_PARSERS`, add
    `"DBPROPERTIES": lambda self: self.expression(exp.DbPropertiesProperty(expressions=self._parse_wrapped_properties()))`
  - override `_parse_with_property` so that `WITH DBPROPERTIES` is matched
    before falling through to `super()`. The base `PROPERTY_PARSERS["WITH"]`
    already dispatches there.
- `sqlglot/generators/databricks.py` (`DatabricksGenerator`):
  - `TRANSFORMS[exp.DbPropertiesProperty] = lambda self, e: f"WITH DBPROPERTIES {self.wrap(self.expressions(e, flat=True))}"`
  - `PROPERTIES_LOCATION[exp.DbPropertiesProperty] = exp.Properties.Location.POST_SCHEMA`
- `sqlglot/generator.py`: `PROPERTIES_LOCATION[exp.DbPropertiesProperty] = exp.Properties.Location.UNSUPPORTED`
  so other dialects warn instead of emitting invalid SQL.

The maintainers may prefer to put this in a parent dialect class. Leave that
to them, and keep the issue about Databricks.

**Tests** (`tests/dialects/test_databricks.py`)

```python
self.validate_identity("CREATE SCHEMA s WITH DBPROPERTIES ('a'='b')")
self.validate_identity("CREATE DATABASE s WITH DBPROPERTIES ('a'='b')")
self.validate_identity(
    "CREATE SCHEMA IF NOT EXISTS s COMMENT 'c' LOCATION '/l' WITH DBPROPERTIES ('a'='b', 'c.d'='e')"
)
self.validate_identity(
    'CREATE DATABASE s WITH DBPROPERTIES ("a"="b")',
    "CREATE DATABASE s WITH DBPROPERTIES ('a'='b')",
)
```

---

## 2. `MANAGED LOCATION` on `CREATE SCHEMA`

**Reference:** https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-schema
(`[ MANAGED LOCATION location_path ]`, Unity Catalog)

**Repro**

```python
sqlglot.parse_one(
    "CREATE SCHEMA s MANAGED LOCATION 's3://b/p'", read="databricks"
)  # Command
```

**Expected:** `exp.Create(kind="SCHEMA")` with a property node that holds the
path. Round-trips unchanged.

**Issue text**

> **Title:** Databricks: `CREATE SCHEMA … MANAGED LOCATION '…'` falls back to Command
>
> Unity Catalog schemas take `MANAGED LOCATION` (Databricks docs linked above).
> `parse_one("CREATE SCHEMA s MANAGED LOCATION 's3://b/p'", read="databricks")`
> returns `exp.Command`. Tested on 30.37.0.

**Implementation sketch**

- New node `ManagedLocationProperty(Property)` with `arg_types = {"this": True}`.
- `DatabricksParser.PROPERTY_PARSERS["MANAGED"]`: match `LOCATION` with
  `_match_text_seq`. If it doesn't follow, retreat and return `None`, then
  `_parse_property_assignment(exp.ManagedLocationProperty)`.
  `MANAGED` is a plain `VAR` token, so it stays usable as an identifier.
  This was checked: `SELECT managed FROM t` still parses.
- Generator: `TRANSFORMS[exp.ManagedLocationProperty]` emits
  `MANAGED LOCATION <path>`, with `PROPERTIES_LOCATION[...] = POST_SCHEMA` in
  `DatabricksGenerator` and `UNSUPPORTED` in the base generator.

**Tests**

```python
# test_databricks.py
self.validate_identity("CREATE SCHEMA s MANAGED LOCATION 's3://b/p'")
self.validate_identity(
    "CREATE SCHEMA IF NOT EXISTS s COMMENT 'c' MANAGED LOCATION 's3://b/p'"
)
self.validate_identity("SELECT managed FROM t")
```

---

## 3. `CREATE [EXTERNAL] VOLUME`

**Reference:** https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-volume

```
CREATE [ EXTERNAL ] VOLUME [ IF NOT EXISTS ] volume_name
    [ LOCATION location_path ]
    [ COMMENT comment ]
```

**Repro**

```python
sqlglot.parse_one(
    "CREATE VOLUME IF NOT EXISTS s.v COMMENT 'x'", read="databricks"
)  # Command
sqlglot.parse_one(
    "CREATE EXTERNAL VOLUME s.v LOCATION 's3://b/p'", read="databricks"
)  # Command
```

**Expected:** `exp.Create(kind="VOLUME", this=Table(...), exists=...)`. Properties
are `ExternalProperty`, `LocationProperty` and `SchemaCommentProperty`, all of
which already exist. Round-trips unchanged.

**Issue text**

> **Title:** Databricks: support `CREATE [EXTERNAL] VOLUME`
>
> Unity Catalog volumes are created with
> `CREATE [EXTERNAL] VOLUME [IF NOT EXISTS] name [LOCATION path] [COMMENT c]`
> (docs linked above). sqlglot 30.37.0 parses these as `exp.Command`. All the
> property nodes needed already exist (`ExternalProperty`, `LocationProperty`,
> `SchemaCommentProperty`), so only the creatable kind is missing.
> `DROP VOLUME` has the same problem.

**Implementation sketch.** There are two options. The first fits sqlglot's style better:

- **Option A (token):** add `TokenType.VOLUME`. Map `"VOLUME"` to it in the
  Databricks tokenizer `KEYWORDS`, add it to `DatabricksParser.DB_CREATABLES`
  (so `CREATE`/`DROP` handle it), and add it to `ID_VAR_TOKENS` / `TABLE_ALIAS_TOKENS`
  so that `volume` still works as an identifier. `EXTERNAL` is already a
  `POST_CREATE` property, so `CREATE EXTERNAL VOLUME` should then work through
  the existing `_parse_create` path. `CREATE TABLE volume (…)` and
  `SELECT volume FROM t` must keep working, so test them.
- **Option B (text match, no new token):** in `DatabricksParser._parse_create`,
  match `[EXTERNAL] VOLUME` with `_match_text_seq` before calling `super()`, then
  parse `_parse_exists(not_=True)`, `_parse_table_parts()` and
  `_parse_properties()`, and build `exp.Create(kind="VOLUME", …)`. This was
  tested as a subclass (see appendix). It's self-contained, but it duplicates a
  little of `_parse_create`.

The generator needs no change for option A or B, because `create_sql` already
renders `kind` and `POST_CREATE`/`POST_SCHEMA` properties.

**Tests**

```python
self.validate_identity("CREATE VOLUME c.s.v")
self.validate_identity("CREATE VOLUME IF NOT EXISTS s.v COMMENT 'x'")
self.validate_identity("CREATE EXTERNAL VOLUME s.v LOCATION 's3://b/p' COMMENT 'c'")
self.validate_identity("DROP VOLUME IF EXISTS s.v")
self.validate_identity("CREATE TABLE volume (a INT)")
self.validate_identity("SELECT volume FROM t")
```

---

## 4. `DEEP CLONE`

**Reference:** https://docs.databricks.com/aws/en/sql/language-manual/delta-clone

```
CREATE [OR REPLACE] TABLE [IF NOT EXISTS] t [SHALLOW | DEEP] CLONE source [VERSION|TIMESTAMP AS OF …] [TBLPROPERTIES …] [LOCATION …]
```

**Repro:** `CREATE TABLE t SHALLOW CLONE s` parses, but `CREATE TABLE t DEEP CLONE s`
returns `exp.Command`.

**Implementation sketch:** in `Parser._parse_create` (sqlglot/parser.py, next to
`shallow = self._match_text_seq("SHALLOW")`), also accept `DEEP`:
`deep = not shallow and self._match_text_seq("DEEP")`. Add `"deep": False` to
`exp.Clone.arg_types` (sqlglot/expressions/ddl.py), and have `Generator.clone_sql`
emit `"DEEP "` when it is set. Plain `CLONE` means deep in Databricks, so
keeping `deep` only to round-trip the explicit keyword is enough.

**Tests**

```python
self.validate_identity("CREATE TABLE t DEEP CLONE s")
self.validate_identity("CREATE OR REPLACE TABLE t SHALLOW CLONE s")
```

---

## 5. `ALTER SCHEMA … SET DBPROPERTIES` (low priority)

`ALTER SCHEMA s SET DBPROPERTIES ('a'='b')` returns `exp.Command` with
`read="databricks"`.
Reference: https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-alter-schema Once #1 exists, this can reuse `DbPropertiesProperty`
inside the existing `ALTER … SET` handling (`exp.AlterSet`). Add `SCHEMA`/`DATABASE`
to the dialect's `ALTERABLES` if they aren't already there.

## 6. `CREATE CATALOG` (low priority)

`CREATE CATALOG [IF NOT EXISTS] c [MANAGED LOCATION …] [COMMENT …]` returns
`exp.Command`. Same approach as #3, and it reuses `ManagedLocationProperty` from #2.
Reference: https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-catalog

## Also seen, not proposed

| Statement | Result on 30.37.0 |
|---|---|
| `VACUUM t RETAIN 168 HOURS` | `exp.Command` (round-trips) |
| `MSCK REPAIR TABLE t` | `exp.Command` (round-trips) |
| `CREATE TABLE t (a INT) … DEFAULT COLLATION UTF8_BINARY` / `CREATE SCHEMA s DEFAULT COLLATION …` | `exp.Command` |
| `CREATE TABLE t (a INT MASK m) WITH ROW FILTER f ON (a)` | `ParseError` |
| `a INT GENERATED BY DEFAULT AS IDENTITY` | Parses. The AST keeps `INT`, but the Databricks generator writes `BIGINT` on purpose. This isn't a bug, just worth knowing. |

---

## Appendix: dialect subclass

This code was tested on sqlglot 30.37.0. It covers #1, #2 and #3 (option B)
without changing sqlglot. It's the code a downstream project can ship until
upstream catches up, and it's a starting point for a fork.

```python
from sqlglot import exp
from sqlglot.dialects.databricks import Databricks
from sqlglot.generators.databricks import DatabricksGenerator
from sqlglot.parsers.databricks import DatabricksParser


class DbPropertiesProperty(exp.Property):
    arg_types = {"expressions": True}


class ManagedLocationProperty(exp.Property):
    arg_types = {"this": True}


class ExtendedDatabricksParser(DatabricksParser):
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


class ExtendedDatabricksGenerator(DatabricksGenerator):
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


class ExtendedDatabricks(Databricks):
    Parser = ExtendedDatabricksParser
    Generator = ExtendedDatabricksGenerator
```

Verified behaviour with `dialect=ExtendedDatabricks`:

| Input | Result |
|---|---|
| `CREATE SCHEMA s WITH DBPROPERTIES ('a'='b')` | `Create`, `[DbPropertiesProperty]`, round-trips |
| `CREATE SCHEMA IF NOT EXISTS s COMMENT 'hi' LOCATION '/l' WITH DBPROPERTIES ('a'='b', 'c.d'='e')` | `Create`, `[SchemaCommentProperty, LocationProperty, DbPropertiesProperty]` |
| `CREATE DATABASE … WITH DBPROPERTIES ("k"="v")` | `Create`. Double-quoted strings are normalised to single quotes. |
| `CREATE SCHEMA s COMMENT 'x' MANAGED LOCATION 's3://x'` | `Create`, `[SchemaCommentProperty, ManagedLocationProperty]` |
| `CREATE VOLUME c.s.v` | `Create(kind=VOLUME)` |
| `CREATE EXTERNAL VOLUME s.v LOCATION 's3://x' COMMENT 'c'` | `Create`, `[ExternalProperty, LocationProperty, SchemaCommentProperty]` |
| `CREATE VOLUME s.v BOGUS STUFF` | `Command` (same fallback as sqlglot) |
| `SELECT managed, volume FROM t`, `CREATE TABLE volume (managed INT)` | Unchanged |

The subclass relies on private parser methods (`_parse_property_assignment`,
`_parse_wrapped_properties`, `_parse_with_property`, `_parse_create`,
`_match_text_seq`, `_retreat`). These have been stable, but they're not
public API, so pin sqlglot to an exact version, cover the subclass with tests,
and run them whenever you bump the pin.
