# Plan: replace sqlparse with sqlglot

**Status:** Done (all phases in one PR, cluster tests run in CI)
**Date:** 2026-12-01 (updated 2026-12-02)

The code is in [`src/spetlr/sqlparsing/`](../src/spetlr/sqlparsing/). Where the
implementation differs from the plan below, the section says so under
"As built".
**Scope:** `spetlr.configurator.sql`, `spetlr.sql.SqlExecutor`, `spetlr.schema_manager.spark_schema`

## 1. Why

spetlr uses [`sqlparse`](https://github.com/andialbrecht/sqlparse) (`>=0.4.4`). sqlparse is a non-validating *tokenizer with light grouping*. It
knows little about Spark/Databricks, so we patch it:

- [`init_sqlparse.py`](../src/spetlr/configurator/sql/init_sqlparse.py) **mutates
  the process-wide default `Lexer`**. It splices extra regexes into position 38 of
  `keywords.SQL_REGEX` (`IF NOT EXISTS`, `ZORDER BY`, `PARTITIONED BY`, `CLUSTERED BY`,
  `WITH DBPROPERTIES`, `DEEP|SHALLOW CLONE`, …) and adds Databricks keywords. This
  depends on sqlparse internals (the magic index `38`), and it changes sqlparse's
  behaviour for any other library in the same Python process.
- It runs a hand-picked list of `grouping.*` functions instead of sqlparse's own.
- On top of the flat token stream, spetlr has hand-written recursive-descent walkers
  for `CREATE TABLE|SCHEMA|VIEW` and for column schemas.

[`sqlglot`](https://github.com/tobymao/sqlglot) is a real SQL parser with a
maintained `databricks` dialect. It produces a typed AST, keeps comments, and has
no runtime dependencies. Most of the custom code above would become AST lookups.

### Pros and cons

**For switching to sqlglot**

- **A real parser instead of a tokenizer.** Clauses come back as typed nodes
  (`LocationProperty`, `PartitionedByProperty`, `ClusteredByProperty`, `ColumnDef`,
  …). About 600 lines of hand-written token walking in `configurator/sql/` and
  `schema_manager/spark_schema.py` shrink to AST lookups.
- **No global monkey-patching.** `init_sqlparse.py` changes sqlparse's default
  lexer for the whole Python process and depends on a magic index (`38`) into
  sqlparse internals. sqlglot gets dialect behaviour from subclasses that only
  affect our own calls.
- **A maintained Databricks dialect.** `CLUSTER BY [AUTO]`, `OPTIMIZE … ZORDER BY`,
  `GENERATED`, `DEFAULT`, `TIMESTAMP_NTZ`, `VARIANT`, `SHALLOW CLONE`, `>>` and
  `::` casts already work. With sqlparse, every new keyword is our job.
- **Room to grow.** `CREATE TABLE … AS SELECT` (today `NotImplementedError`) and
  newer column types become easy to support.
- **Pure Python, no runtime dependencies.** That makes it easy to install on
  Databricks clusters, and an optional Rust tokenizer (`sqlglot[rs]`) is
  available.
- **Actively developed**, with frequent releases and a large test suite.

**Against switching, or costs to plan for**

- **Placeholders aren't SQL.** The configurator parses files that still contain
  `{name}` placeholders, and sqlglot fails or degrades to `exp.Command` on them.
  We need reversible masking (5.1). It's simple, but it's one more layer to
  maintain.
- **Dialect gaps that matter to us.** `CREATE SCHEMA … WITH DBPROPERTIES`,
  `MANAGED LOCATION` and `CREATE VOLUME` don't parse into an AST. Until they're
  fixed upstream, we carry a small dialect subclass that relies on sqlglot's
  parser internals (5.2, [sqlglot-upstream-changes.md](sqlglot-upstream-changes.md)).
- **Upstream doesn't accept outside pull requests.** sqlglot now only takes pull
  requests from its maintainers. We can open issues, but we can't control when
  or whether they're fixed, so the subclass may be permanent.
- **Fast-moving API.** sqlglot releases often and has had 30 major versions.
  Node classes, argument names and module layout change (for example, parsers
  moved into `sqlglot/parsers/` in v30). We pin sqlglot to one exact version
  (see 7), so upgrades are deliberate, but each one may need work in
  `spetlr/sqlparsing`.
- **Silent degradation.** Anything sqlglot doesn't understand becomes
  `exp.Command` with a log warning instead of an error. We must treat `Command`
  as a hard failure wherever we need structure, or bad DDL passes through
  unnoticed.
- **Stricter than sqlparse.** sqlparse never fails. sqlglot raises on things
  like unterminated strings, and may reject odd SQL that spetlr used to accept.
  That is a behaviour change for users, even if Spark would reject the same SQL
  later.
- **Regenerated SQL is normalised.** sqlglot changes the case of keywords and
  types, quoting and comment style when it regenerates SQL (`= true` → `=TRUE`,
  `int` → `INT`). That's acceptable: `SqlExecutor` output and `_raw_sql_schema`
  only have to keep string literals exact (see requirement 4). The case of SQL
  keywords, types and identifiers was never guaranteed.
- **Package size.** It's a larger package than sqlparse (several MB installed).
  That makes no practical difference on Databricks.
- **Migration effort.** About a few focused days, plus a full cluster test run,
  spread over the phases in section 6.

**Verdict:** worth doing for the configurator and `get_schema`, where a real AST
replaces fragile token walking. For `SqlExecutor`, use only sqlglot's tokenizer,
which is robust and keeps the exact source text.

## 2. Where sqlparse is used today

| Area | Files | What it does with sqlparse |
|---|---|---|
| Custom lexer setup | `configurator/sql/init_sqlparse.py` | Patches lexer, exposes `parse()` |
| Magic comments | `configurator/sql/comments.py` | Collects `-- spetlr.configurator key: ...` comment tokens, parses them as YAML |
| DDL extraction | `configurator/sql/create.py`, `table.py`, `db.py`, `view.py`, `substructures.py`, `utils.py`, `types.py`, `exceptions.py`, `StatementBlocks.py` | Token walker that turns `CREATE ...` into the configurator details dict (`name`, `path`, `format`, `schema`, `partitioned_by`, `cluster_by`, `clustered_by`, `options`, `tblproperties`, `dbproperties`, `comment`, `_is_view`, `_raw_sql_schema`) |
| Entry points | `configurator/sql/parse_sql.py` | `parse_sql_code_to_config`, `parse_single_sql_statement` (used by `deltaspec`) |
| Statement splitting | `sql/SqlExecutor.py` | Splits on `;` outside strings and comments, drops statements that only contain comments |
| Schema strings | `schema_manager/spark_schema.py` | `get_schema("a int, b struct<...>")` → `pyspark.sql.types.StructType` |

Dependency declared in [`pyproject.toml`](../pyproject.toml) (`sqlparse>=0.4.4`).

## 3. The non-standard SQL we have to support

These requirements come from the existing tests and SQL fixtures
(`tests/local/configurator/sql/test1.sql`, `tests/local/sql/sql/test1.sql`,
`tests/local/delta/sql/tables.sql`, `tests/local/test_get_schema.py`):

1. **Python `str.format` placeholders, parsed *before* substitution.** The
   configurator reads SQL files that still contain placeholders:
   - inside identifiers: `my_db1{ID}`, `{MySparkDb}.tbl1`
   - inside strings: `LOCATION "/{MNT}/foo/bar/"`
   - **as a whole column list entry**: `( {MyAlias_schema}, another int )`
2. **Magic comments** (`-- spetlr.configurator key: X`, case-insensitive) before or
   inside a statement. A statement can be *only* magic comments followed by `;`,
   which defines an alias.
3. **Notebook cell separators** (`-- COMMAND ----------`): today they end a statement,
   like `;`. **We drop this.** After the migration they are ordinary comments, and
   only `;` ends a statement (5.3).
4. **Statement text must mean the same SQL.** `SqlExecutor.get_statements` and
   `_raw_sql_schema` must keep **string literals** exactly as written. They don't
   have to keep the case of SQL objects (keywords, types, identifiers). Today's
   output happens to keep the source text byte for byte, including leading
   whitespace and comments (asserted in `test_configurator.py`), but that was a
   side effect of the sqlparse code, not a guarantee. The new code can rely on
   this and doesn't have to reproduce it.
5. **Spark/Databricks DDL clauses**: `USING`, `OPTIONS`, `PARTITIONED BY`,
   `CLUSTER BY`, `CLUSTERED BY … SORTED BY … INTO n BUCKETS`, `LOCATION`, `COMMENT`,
   `TBLPROPERTIES` (including dotted keys like `my.key.3=true`), and
   `WITH DBPROPERTIES` on `CREATE SCHEMA|DATABASE`.
6. **Column schema syntax**: `name:type` and `name type`, `struct<>`, `array<>`,
   `map<,>`, `decimal(p,s)`, `NOT NULL`, `COMMENT "..."`, `GENERATED ALWAYS AS (...)`,
   `GENERATED ... AS IDENTITY`, `DEFAULT expr`, and comments inside type definitions.
7. **Double-quoted strings** (`COMMENT "x"`). These are string literals in Spark,
   not identifiers.
8. **Tolerance.** Statements we don't understand (`OPTIMIZE`, `VACUUM`, `MSCK`, DML,
   …) must still split and execute correctly. Only `CREATE` statements with a magic
   `key` comment need full understanding.

## 4. Probe results (sqlglot 30.37.0, `read="databricks"`)

I ran quick probes against the test fixtures. The scripts are not committed;
the results are summarised below.

| Case | Result |
|---|---|
| Tokenizing every fixture file, including those with `{placeholders}` | ✅ Works. Comments are attached to tokens (`token.comments`). |
| Parsing files that contain `{placeholders}` | ❌ `ParseError: Expecting )` at `( {MyAlias_schema}, ...`. Needs masking (see 5.1). |
| Placeholders replaced by sentinel identifiers (`my_db1__ph0__`, `__ph0__.tbl1`, `( __ph1__, another int )`, `'/__ph2__/foo'`) | ✅ Parses. The bare sentinel in the column list becomes an `Identifier` in `Schema.expressions`. |
| Magic comments | ✅ Leading comments end up on `statement.comments`. A comment-only statement followed by `;` parses as `exp.Semicolon` that carries the comments. Empty statements give `None`. |
| `CREATE TABLE` with every clause from point 5 above | ✅ Each clause is a typed property: `FileFormatProperty`, `OptionsProperty`, `PartitionedByProperty`, `ClusterProperty`, `ClusteredByProperty`, `SchemaCommentProperty`, `LocationProperty`. TBLPROPERTIES entries are bare `Property` nodes. A dotted key comes back as a `Dot` expression, so call `.sql()` on it to get the key text. |
| Double-quoted strings | ✅ Treated as string literals. |
| `CREATE OR REPLACE VIEW ... COMMENT ... AS SELECT` | ✅ `Create(kind=VIEW)` |
| `CREATE DATABASE ... COMMENT ... LOCATION ...` | ✅ `Create(kind=SCHEMA)` |
| `CREATE SCHEMA ... WITH DBPROPERTIES (...)` | ⚠️ Falls back to `exp.Command` (opaque text) and logs a warning |
| `CREATE SCHEMA ... MANAGED LOCATION ...` | ⚠️ Falls back to `exp.Command` |
| `CREATE VOLUME ... COMMENT ...` (used in `tests/local/configurator/sql/test1.sql`) | ⚠️ Falls back to `exp.Command` |
| Every `.sql` fixture under `tests/`, placeholders masked | 29 statements parse into typed nodes. The only 3 that fall back to `exp.Command` are the two `CREATE DATABASE … WITH DBPROPERTIES` and the `CREATE VOLUME`. |
| `CREATE TABLE ... AS SELECT` | ✅ (currently `NotImplementedError` in spetlr) |
| `OPTIMIZE t ZORDER BY (a)` | ✅ `exp.Optimize` |
| `VACUUM t`, `CREATE CATALOG c` | ⚠️ `exp.Command`. That's fine, because we only need to split these, not understand them. |
| `SELECT 1 >> 2` | ✅ (sqlparse needed a regex hack for this) |
| Full `get_schema` fixture (struct with `:` and comments, map, decimal, NOT NULL across a line break, COMMENT, GENERATED, DEFAULT) wrapped as `CREATE TABLE x (...)` | ✅ Typed `ColumnDef` / `DataType` tree, with constraints for NOT NULL, COMMENT, GENERATED. Identifier case is preserved. |

**Conclusion:** sqlglot covers almost everything natively. There are three gaps:

1. **Placeholders**: solved by reversible masking (5.1).
2. **`WITH DBPROPERTIES` / `MANAGED LOCATION` on schemas, and `CREATE VOLUME`**:
   solved with a small dialect subclass (5.2), and reported upstream. The details
   are in [sqlglot-upstream-changes.md](sqlglot-upstream-changes.md).
3. **Statement text**: splitting slices the source text using token offsets
   (5.3), so statements come out unchanged anyway. `_raw_sql_schema` is
   regenerated from the AST (5.4), which is allowed because only string literals
   must stay exact (requirement 4).

## 5. Target design

Put the new code in one internal package, `spetlr/sqlparsing/`, so that no other
module imports sqlglot directly:

```
src/spetlr/sqlparsing/
  __init__.py
  dialect.py        # SpetlrDatabricks(Databricks): parser extensions
  placeholders.py   # mask / unmask {name} placeholders
  split.py          # statement splitting with exact source slices + comments
  ddl.py            # CREATE TABLE/SCHEMA/VIEW -> configurator details dict
  schema.py         # column definitions -> pyspark StructType
```

### 5.1 Placeholder masking

- Regex: `\{(\w+)\}`, but leave escaped `{{` / `}}` alone.
- Replace each placeholder with a unique sentinel that is a valid identifier
  fragment, e.g. `__spetlr_ph_0__`, and keep a `dict[sentinel, original]`.
- After extraction, map every string we output (names, paths, raw schema text)
  back with a single reverse replace.
- A sentinel left on its own in a column list (`{MyAlias_schema}`) shows up as an
  `exp.Identifier` instead of an `exp.ColumnDef`. The DDL walker keeps it as
  raw text, which matches today's behaviour, because the raw schema string is
  substituted later.

### 5.2 Dialect subclass

Since v30, sqlglot keeps a dialect's parser and generator in their own modules
(`sqlglot/parsers/`, `sqlglot/generators/`), not as nested classes. So we subclass
`DatabricksParser` and `DatabricksGenerator` directly and attach them to a
`Databricks` subclass:

```python
from sqlglot import exp
from sqlglot.dialects.databricks import Databricks
from sqlglot.generators.databricks import DatabricksGenerator
from sqlglot.parsers.databricks import DatabricksParser


class DbPropertiesProperty(exp.Property):
    arg_types = {"expressions": True}


class ManagedLocationProperty(exp.Property):
    arg_types = {"this": True}


class SpetlrDatabricksParser(DatabricksParser):
    # CREATE SCHEMA ... WITH DBPROPERTIES (k = v, ...)  -> DbPropertiesProperty
    # CREATE SCHEMA ... MANAGED LOCATION 'path'         -> ManagedLocationProperty
    # CREATE [EXTERNAL] VOLUME [IF NOT EXISTS] name ... -> exp.Create(kind="VOLUME")
    ...


class SpetlrDatabricksGenerator(DatabricksGenerator):
    # TRANSFORMS and PROPERTIES_LOCATION (POST_SCHEMA) for the two new
    # properties, so parsed statements round-trip.
    ...


class SpetlrDatabricks(Databricks):
    Parser = SpetlrDatabricksParser
    Generator = SpetlrDatabricksGenerator
```

The full, tested code is in the
[appendix of sqlglot-upstream-changes.md](sqlglot-upstream-changes.md#appendix-dialect-subclass)
(there named `ExtendedDatabricks`). Copy it from there. The `VOLUME` support
lets the configurator read a volume's name and comment.

The subclass uses private parser methods (`_parse_create`, `_parse_with_property`,
`_parse_property_assignment`, `_parse_wrapped_properties`, `_match_text_seq`,
`_retreat`). That's one reason we pin sqlglot (see 7).

Keep this as small as possible and add a test for each extension. sqlglot only
accepts pull requests from its maintainers, so report each gap as an issue using
[sqlglot-upstream-changes.md](sqlglot-upstream-changes.md), and remove our override
once a released sqlglot version includes it.

### 5.3 Statement splitting (`SqlExecutor`, configurator)

Don't use `sqlglot.parse` for splitting. Use the **tokenizer**:

1. Only `;` ends a statement. `-- COMMAND ----------` is an ordinary comment,
   and the `statement_spliter` parameter of `SqlExecutor` is **removed**, including
   `statement_spliter=None` (no splitting) and custom markers. This ships in the first
   18.x release (18.0.0), which isn't released yet. Users who relied on other markers add `;` where they want a
   split, which is a small change.
2. `Tokenizer(dialect=...).tokenize(text)`. Each token has `start`/`end`
   character offsets and attached `comments`.
3. Cut the text at each `TokenType.SEMICOLON` token. Each slice is the source
   text of one statement. This is simpler than parsing and regenerating each
   statement, and it doesn't fail on statements sqlglot can't parse. That it keeps
   the text unchanged is a bonus, not a requirement (requirement 4).
4. A statement "contains code" if it has at least one non-semicolon token.
   Comments are not tokens in sqlglot, so this replaces the current
   "strip comment tokens and see if anything is left" logic.
5. Magic comments for a statement are the `comments` of its tokens. Reading
   them from the token stream rather than the AST is deliberate: it also picks
   up comments in the middle of a statement, which sqlparse did, without
   depending on how sqlglot attaches comments to AST nodes.

   **As built:** comments are read from the text *between* the tokens of each
   statement slice, by position, not from `token.comments`. The tokenizer
   attaches comments that come before a `;` to the *previous* token, which for
   a comment-only alias statement is the previous statement's `;`. Token
   offsets are exact, so the gaps between tokens contain only whitespace and
   comments.

The tokenizer runs on placeholder-free text in `SqlExecutor` (after `.format`)
and on masked text in the configurator.

### 5.4 DDL extraction (configurator)

For each split statement that has a `key` magic comment:

```python
stmt = sqlglot.parse_one(masked_sql, dialect=SpetlrDatabricks)
if not isinstance(stmt, exp.Create): return {}
kind = stmt.kind            # TABLE | SCHEMA | VIEW
props = stmt.args.get("properties")
# FileFormatProperty -> format, LocationProperty -> path,
# SchemaCommentProperty -> comment, PartitionedByProperty -> partitioned_by,
# ClusterProperty -> cluster_by, ClusteredByProperty -> clustered_by{cols,buckets,sorted_by},
# OptionsProperty -> options, bare Property -> tblproperties, (dialect) -> dbproperties
```

- `name` = `stmt.this` table/schema name rendered with `.sql()` and unmasked.
  Backticks are stripped, as today.
- `schema.sql` / `_raw_sql_schema`: **regenerate from the AST**, i.e. join
  `col.sql(dialect=SpetlrDatabricks)` over the schema's column entries, then
  unmask placeholders. This needs no token-offset bookkeeping. The result uses
  different case (`int` → `INT`) and comment style, which is allowed because
  only string literals must stay exact (requirement 4). sqlglot keeps the case
  of identifiers, so column names come out as written. It also writes
  `GENERATED … AS IDENTITY` columns as `BIGINT`, which is harmless because
  Delta only allows `BIGINT` identity columns. A whole-entry placeholder
  (`{MyAlias_schema}`) comes out as its sentinel and is unmasked like any other.
- Keep `StatementBlocks.get_simple_structure()` unchanged as the output contract.
- `CREATE TABLE … AS SELECT` keeps raising `NotImplementedError`, as today.
  sqlglot parses it, so supporting it later is a separate, small piece of work.
- Error policy: a parse error or `exp.Command` fallback on a statement that has a
  `key` raises `SpetlrConfiguratorInvalidSqlException` with the sqlglot message.
  Without a `key`, ignore it.

  **As built:** only an `exp.Command` that starts with `CREATE` raises. Other
  statements with a key that sqlglot only parses as a command (`VACUUM`, `MSCK`,
  …) give no details, as before. Placeholders in error messages are unmasked.

This replaces `create.py`, `table.py`, `db.py`, `view.py`, `substructures.py`,
`utils.py`, `types.py`, `exceptions.py` and the sqlparse part of `comments.py`.
The YAML handling in `comments.py` stays.

### 5.5 Schema strings (`get_schema`)

- Wrap the input as `CREATE TABLE __t (<schema>)`, parse it, and walk
  `Schema.expressions` (`ColumnDef`).
- Map `exp.DataType.Type` to pyspark: `TEXT → StringType`,
  `INT → IntegerType`, `BIGINT → LongType`, `TINYINT → ByteType`,
  `SMALLINT → ShortType`, `FLOAT → FloatType`, `DOUBLE → DoubleType`,
  `DECIMAL(p,s) → DecimalType`, `BOOLEAN`, `DATE`, `TIMESTAMP`, `BINARY`,
  `TIMESTAMP_NTZ → TimestampNTZType`, `VARIANT → VariantType`,
  and recurse into `STRUCT`, `ARRAY` and `MAP`.
- Constraints: `NotNullColumnConstraint` sets `nullable=False`, and
  `CommentColumnConstraint` sets `metadata["comment"]`. Ignore
  `GeneratedAsIdentity…`, `ComputedColumnConstraint` and `DefaultColumnConstraint`,
  as today.
- Keep `SchemaExtractionError` / `NotImplementedError` for unsupported types
  (e.g. `INTERVAL`).
- `TIMESTAMP_NTZ` and `VARIANT` are already supported (commit b479f08) and must
  keep working. As today, they're only available when the installed pyspark
  provides the type, and an older pyspark reports just the missing type. The
  tests in `tests/local/test_get_schema.py` and `tests/cluster/delta/test_variant.py`
  cover this. Other types that sqlglot knows but the current parser rejects
  (e.g. `VOID`, `VARCHAR`, `CHAR`) keep raising.

  **As built:** `get_schema` parses with a variant of the dialect that accepts
  user-defined type names, so that an unknown type like `foo` still raises
  `NotImplementedError` naming it. sqlglot can't parse an unknown type inside
  `struct<>`, so that case raises `SchemaExtractionError` with sqlglot's message.
  The type table moved to `spetlr.sqlparsing.schema._SIMPLE_TYPES`.

## 6. Migration phases

Each phase is a separate PR. sqlparse stays installed until phase 6.

**As built:** all phases went into one PR, one commit for phase 0 and one for
the switch, so that the snapshot in phase 0 was taken with the old code. The
snapshot is `tests/local/sqlparsing/characterization.json`. The differential
test of phase 2 is the same snapshot test.

**Phase 0: lock down current behaviour (no sqlglot yet)**
- Add characterization tests that store the current output of
  `parse_sql_code_to_config`, `parse_single_sql_statement`,
  `SqlExecutor.chop_and_substitute` and `get_schema` for every `.sql` fixture
  under `tests/`, plus extra edge cases:
  - a magic comment between the table name and `(`
  - `;` inside strings and block comments
  - `{{escaped}}` braces
  - backtick-quoted names
  - nested struct with comments
  - an empty file
  - a file that is only comments
  - unterminated string
- These are the acceptance tests for every later phase. Compare SQL text
  outputs (`_raw_sql_schema`, statement text) ignoring case outside string
  literals, so they test the real contract (requirement 4) and not today's
  byte-for-byte output.

**Phase 1: foundation**
- Add `sqlglot` to the `dependencies` in `pyproject.toml`, pinned to an exact
  version (`sqlglot==30.37.0`, or the latest at the time). This is the one
  runtime dependency spetlr pins (see risks).
- Add `spetlr/sqlparsing/` with `placeholders.py` and `dialect.py` (DBPROPERTIES,
  MANAGED LOCATION, VOLUME), with unit tests.
- Open the upstream sqlglot issues for the dialect gaps
  ([sqlglot-upstream-changes.md](sqlglot-upstream-changes.md)).

**Phase 2: statement splitting**
- `split.py`, then switch `SqlExecutor.chop_and_substitute` and the loop in
  `parse_sql_code_to_config` over to it.
- Run the old and new splitter side by side over the fixture corpus in a
  test (differential test).

**Phase 3: schema strings**
- `schema.py`, then switch `get_schema` over. Keep the public signature and
  exceptions.

**Phase 4: DDL extraction**
- `ddl.py`, then switch `parse_sql_code_to_config` / `parse_single_sql_statement`
  over to it. Check `deltaspec` (`DeltaTableSpec`, `DeltaDatabaseSpec`) and the
  cluster tests that use it.

**Phase 5: run cluster tests**
- Run the full integration pipeline (`tests/cluster`) against Databricks.

**Phase 6: remove sqlparse**
- Delete `init_sqlparse.py` and the old walker modules, and drop `sqlparse` from
  `pyproject.toml`. (`uv.lock` isn't committed.) `more_itertools` was only used
  by the old walkers, so it was dropped too.
- No deprecation stub: `init_sqlparse` and the walker modules are removed
  outright in the first 18.x release. They were never public API. Mention the removal
  in the release notes, in case anyone imported them.

## 7. Risks and how to handle them

| Risk | Mitigation |
|---|---|
| **sqlglot changes fast.** v30 at time of writing, with frequent major versions and AST changes, and our dialect subclass (5.2) uses private parser methods. | Pin sqlglot to an exact version (`==`). This is an exception to spetlr's no-pinning rule. It's acceptable because sqlglot is an internal implementation detail: users install spetlr to run spetlr, not to use sqlglot themselves, so the pin is unlikely to clash with their own requirements. Only `spetlr/sqlparsing` imports sqlglot, and it only uses the AST classes listed in 5.4 and 5.5. To upgrade, bump the pin in a pull request, and the phase-0 and dialect tests show what broke. |
| **The tokenizer can raise `TokenError`** (e.g. unterminated string), where sqlparse never failed. `SqlExecutor` runs arbitrary user SQL. | Catch the error and raise a clear spetlr error naming the file, rather than silently passing text through. Spark would reject that SQL anyway. Don't fall back to naive splitting. |
| Unknown statements become `exp.Command` and log warnings. | Fine for splitting. Silence the `sqlglot` logger for these calls, or raise its level. |
| Magic comments get attached to a different statement than with sqlparse. | Read comments from tokens per statement slice (5.3), and cover it in the phase-0 tests. |
| `_raw_sql_schema` formatting changes (case, comment style) | Allowed (requirement 4). Phase-0 tests compare it with case ignored outside string literals, and check that string literals are unchanged. |
| **Files that end statements only with `-- COMMAND ----------`** now become one long statement, and Spark fails with an unclear parse error. | For one release, raise a clear spetlr error (naming the file) when a statement has a `-- COMMAND ----------` comment followed by more code, telling the user to add `;`. It's cheap, because the comments are already on the tokens (5.3). List the change, and the removal of `statement_spliter`, in the release notes for the first 18.x release. Fix our own fixtures (`tests/local/configurator/sql/test1.sql`, `tests/local/sql/sql/test1.sql`) by adding the missing `;`. Delete `test_02_marker_splitting` and `test_03_no_splitting`, and drop `statement_spliter=None` from the other tests in `test_SqlExecutor.py` (adjusting the expected statement counts). |
| Sentinel collides with user text | The `__spetlr_ph_N__` prefix is unlikely to clash. Assert the prefix doesn't already appear in the input. |
| Stricter parsing rejects SQL that sqlparse let through, e.g. odd name concatenations | Turn these into explicit errors with good messages, and list them in the release notes. Phase-0 tests show which cases are affected before release. |

**Side benefits**
- No more global monkey-patching of sqlparse.
- `CREATE TABLE ... AS SELECT` becomes easy to support (later, not in this
  migration).
- The custom walkers (~600 lines) shrink to AST lookups.
- `OPTIMIZE` / `ZORDER` are understood instead of being hacked into the lexer.

## 8. Decisions

1. **Package location**: `spetlr/sqlparsing/` (5).
2. **Tokenizer failure in `SqlExecutor`**: raise a clear spetlr error naming the
   file. No fallback to naive splitting (7).
3. **CTAS**: keep raising `NotImplementedError` for now. Support can come later
   as separate work (5.4).
4. **Notebook cell separators**: dropped, along with the `statement_spliter`
   parameter, in the first 18.x release (5.3).
5. **`init_sqlparse`**: removed outright, with no deprecation stub (6).
6. **sqlglot version**: pinned exactly (7).
