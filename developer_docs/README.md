# SPETLR developer documentation

This folder is for people working **on** spetlr: design notes, migration plans,
and internal conventions. Documentation for people **using** the library lives
in [`docs/`](../docs).

Files here are not shipped in the package and are not part of the public API
docs.

## Contents

| Document | Status | Summary |
|---|---|---|
| [sqlglot-migration-plan.md](sqlglot-migration-plan.md) | Proposal | Replace `sqlparse` with `sqlglot` for SQL splitting, DDL extraction and schema parsing. |

## Conventions

- One topic per file, in kebab-case, e.g. `sqlglot-migration-plan.md`.
- Put a status line at the top (Proposal / Accepted / In progress / Done / Rejected)
  and keep the table above up to date.
- Link to code with paths relative to the repository root.
