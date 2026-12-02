# SPETLR developer documentation

This folder is for people working **on** spetlr: design notes, migration plans,
and internal conventions. Documentation for people **using** the library lives
in [`docs/`](../docs).

Files here are not shipped in the package and are not part of the public API
docs.

## Contents

| Document | Status | Summary |
|---|---|---|
| [sqlglot-migration-plan.md](sqlglot-migration-plan.md) | Proposal | Replace `sqlparse` with `sqlglot` for SQL splitting, DDL extraction and schema parsing. Includes pros and cons. |
| [sqlglot-upstream-changes.md](sqlglot-upstream-changes.md) | Draft | Databricks DDL that sqlglot doesn't parse yet (`DBPROPERTIES`, `MANAGED LOCATION`, `VOLUME`, `DEEP CLONE`, …), with issue text, implementation sketches and a tested dialect subclass. Written to be carried over to a sqlglot fork. |

## Conventions

- One topic per file, in kebab-case, e.g. `sqlglot-migration-plan.md`.
- Put a status line at the top (Proposal / Accepted / In progress / Done / Rejected)
  and keep the table above up to date.
- Link to code with paths relative to the repository root.
