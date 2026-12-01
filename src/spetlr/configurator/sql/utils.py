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


# Spark allows querying files directly with names like delta.`/path/to/table`.
# In such names, the backticks around the path must be kept.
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
    Path based names like delta.`/path/to/table` are returned unchanged."""
    parts = _split_name_parts(name)
    if len(parts) == 2 and parts[0].lower() in _PATH_TABLE_FORMATS:
        return name
    return ".".join(
        part[1:-1] if len(part) >= 2 and part[0] == part[-1] == "`" else part
        for part in parts
    )
