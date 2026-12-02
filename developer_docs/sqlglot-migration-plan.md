# Plan: replace sqlparse with sqlglot

**Status:** Proposal
**Date:** 2026-12-01 (updated 2026-12-02)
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
  moved into `sqlglot/parsers/` in v30). Because we don't pin dependencies, a
  new release can break CI without warning, and someone has to fix it promptly.
- **Silent degradation.** Anything sqlglot doesn't understand becomes
  `exp.Command` with a log warning instead of an error. We must treat `Command`
  as a hard failure wherever we need structure, or bad DDL passes through
  unnoticed.
- **Stricter than sqlparse.** sqlparse never fails. sqlglot raises on things
  like unterminated strings, and may reject odd SQL that spetlr used to accept.
  That is a behaviour change for users, even if Spark would reject the same SQL
  later.
- **Exact text must come from the source, not from sqlglot.** sqlglot normalises
  case, quoting and comments when it regenerates SQL (`= true` → `=TRUE`, and
  identity columns are rewritten to `BIGINT`). `SqlExecutor` output and
  `_raw_sql_schema` must therefore be sliced from the original text using token
  offsets (5.3, 5.4).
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
3. **Notebook cell separators** `-- COMMAND ----------` act as statement terminators.
4. **Original text must be preserved.** `SqlExecutor.get_statements` returns the
   exact source text of each statement, including leading whitespace and comments
   (asserted in `test_configurator.py`).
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
3. **Byte-exact statement text**: solved by slicing the source text using token
   offsets instead of regenerating SQL (5.3).

## 5. Target design

Put the new code in one internal package, `spetlr/sqlparsing/` (name open for
discussion), so that no other module imports sqlglot directly:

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

```python
from sqlglot.dialects.databricks import Databricks

class SpetlrDatabricks(Databricks):
    class Parser(Databricks.Parser):
        # extend property parsing for CREATE SCHEMA:
        #   WITH DBPROPERTIES (k=v, ...)
        #   MANAGED LOCATION 'path'
        ...
```

Also make `CREATE VOLUME` parse into an `exp.Create` (kind `VOLUME`), so the configurator
can read its name and comment.

Keep this as small as possible and add a test for each extension. sqlglot only
accepts pull requests from its maintainers, so report each gap as an issue using
[sqlglot-upstream-changes.md](sqlglot-upstream-changes.md), and remove our override
once a released sqlglot version includes it.

### 5.3 Statement splitting (`SqlExecutor`, configurator)

Don't use `sqlglot.parse` for splitting. Use the **tokenizer**:

1. Replace `-- COMMAND ----------` (and any other configured `statement_spliter`
   markers) with `;`, as today.
2. `Tokenizer(dialect=...).tokenize(text)`. Each token has `start`/`end`
   character offsets and attached `comments`.
3. Cut the text at each `TokenType.SEMICOLON` token. Each slice is the exact
   source text of one statement, as `get_statements` requires.
4. A statement "contains code" if it has at least one non-semicolon token.
   Comments are not tokens in sqlglot, so this replaces the current
   "strip comment tokens and see if anything is left" logic.
5. Magic comments for a statement are the `comments` of its tokens. Reading
   them from the token stream rather than the AST is deliberate: it also picks
   up comments in the middle of a statement, which sqlparse did, without
   depending on how sqlglot attaches comments to AST nodes.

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
- `schema.sql` / `_raw_sql_schema`: **slice the original text** between the
  schema's outer parentheses (found with token offsets), so formatting, case
  and comments stay as they were. Regenerating with `.sql()` would normalise
  `int` → `INT` and rewrite comments. That is harmless for `get_schema`, but
  `_raw_sql_schema` is exposed as a configurator detail and could be used in
  user `{...}` replacements.
- Keep `StatementBlocks.get_simple_structure()` unchanged as the output contract.
- Error policy: a parse error or `exp.Command` fallback on a statement that has a
  `key` raises `SpetlrConfiguratorInvalidSqlException` with the sqlglot message.
  Without a `key`, ignore it.

This replaces `create.py`, `table.py`, `db.py`, `view.py`, `substructures.py`,
`utils.py`, `types.py`, `exceptions.py` and the sqlparse part of `comments.py`.
The YAML handling in `comments.py` stays.

### 5.5 Schema strings (`get_schema`)

- Wrap the input as `CREATE TABLE __t (<schema>)`, parse it, and walk
  `Schema.expressions` (`ColumnDef`).
- Map `exp.DataType.Type` to pyspark: `TEXT/VARCHAR/CHAR → StringType`,
  `INT → IntegerType`, `BIGINT → LongType`, `TINYINT → ByteType`,
  `SMALLINT → ShortType`, `FLOAT → FloatType`, `DOUBLE → DoubleType`,
  `DECIMAL(p,s) → DecimalType`, `BOOLEAN`, `DATE`, `TIMESTAMP`, `BINARY`,
  and recurse into `STRUCT`, `ARRAY` and `MAP`.
- Constraints: `NotNullColumnConstraint` sets `nullable=False`, and
  `CommentColumnConstraint` sets `metadata["comment"]`. Ignore
  `GeneratedAsIdentity…`, `ComputedColumnConstraint` and `DefaultColumnConstraint`,
  as today.
- Keep `SchemaExtractionError` / `NotImplementedError` for unsupported types
  (e.g. `INTERVAL`).
- Check the `TIMESTAMP_NTZ`, `VOID` and `VARIANT` types. sqlglot may know types
  that the current parser rejects. Decide whether to support them or keep raising.

## 6. Migration phases

Each phase is a separate PR. sqlparse stays installed until phase 6.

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
- These are the acceptance tests for every later phase.

**Phase 1: foundation**
- Add `sqlglot` to the `dependencies` in `pyproject.toml`, unpinned like every
  other dependency (see risks).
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
  `pyproject.toml` and `uv.lock`.
- Release note: these modules were never public API, but if anyone imports
  `spetlr.configurator.sql.init_sqlparse`, keep a stub for one release that
  emits a `DeprecationWarning`, following recent practice in the repo.

## 7. Risks and how to handle them

| Risk | Mitigation |
|---|---|
| **sqlglot changes fast.** v30 at time of writing, with frequent major versions and AST changes. | Don't pin: spetlr tests against the latest release of every dependency. Instead, only `spetlr/sqlparsing` imports sqlglot, and that package only uses the AST classes listed in 5.4 and 5.5. The phase-0 tests run in CI on every push and catch breakage from a new release. |
| **The tokenizer can raise `TokenError`** (e.g. unterminated string), where sqlparse never failed. `SqlExecutor` runs arbitrary user SQL. | Catch the error and raise a clear spetlr error naming the file, rather than silently passing text through. Spark would reject that SQL anyway. *(Needs a decision, see 8.)* |
| Unknown statements become `exp.Command` and log warnings. | Fine for splitting. Silence the `sqlglot` logger for these calls, or raise its level. |
| Magic comments get attached to a different statement than with sqlparse. | Read comments from tokens per statement slice (5.3), and cover it in the phase-0 tests. |
| `_raw_sql_schema` formatting drift | Slice the source text (5.4) instead of regenerating it. |
| Sentinel collides with user text | The `__spetlr_ph_N__` prefix is unlikely to clash. Assert the prefix doesn't already appear in the input. |
| Stricter parsing rejects SQL that sqlparse let through, e.g. odd name concatenations | Turn these into explicit errors with good messages, and list them in the release notes. Phase-0 tests show which cases are affected before release. |

**Side benefits**
- No more global monkey-patching of sqlparse.
- `CREATE TABLE ... AS SELECT` becomes easy to support.
- The custom walkers (~600 lines) shrink to AST lookups.
- `OPTIMIZE` / `ZORDER` are understood instead of being hacked into the lexer.

## 8. Open decisions

1. **Package name and location**: `spetlr/sqlparsing/` or keep everything under
   `spetlr/configurator/sql/`?
2. **Tokenizer failure in `SqlExecutor`**: raise (recommended) or fall back to
   naive splitting?
3. **New types** (`TIMESTAMP_NTZ`, `VARIANT`, …) in `get_schema`: support them
   now, or keep exact parity first and add them later (recommended)?
4. **CTAS**: keep raising `NotImplementedError`, or start supporting it?
5. **Support window for the deprecated `init_sqlparse` import path**: one release,
   or remove it immediately?
