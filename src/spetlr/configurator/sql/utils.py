import re

import sqlparse
from sqlparse.sql import Statement


def _meaningful_token_iter(tks: Statement):
    """Only return tokens that are potentially meaningful sql"""
    for tk in tks:
        if (
            tk.ttype not in sqlparse.tokens.Whitespace
            and tk.ttype not in sqlparse.tokens.Comment
        ):
            yield tk


# A name part only loses its backticks if it is still a valid identifier
# without them. Letters, digits and underscores are allowed, and so are braces,
# so that configurator placeholders like {DB} or tbl{ID} are unquoted.
# Everything else keeps its quoting, e.g. the path in delta.`/path/to/table`.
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
    Parts that need the backticks keep them, so path based names
    like delta.`/path/to/table` are returned unchanged."""
    return ".".join(_unquote_part(part) for part in _split_name_parts(name))


def _unquote_part(part: str) -> str:
    if len(part) >= 2 and part[0] == part[-1] == "`":
        inner = part[1:-1]
        if _PLAIN_IDENTIFIER.fullmatch(inner):
            return inner
    return part
