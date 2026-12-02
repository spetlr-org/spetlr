"""Split sql code into statements, using the sqlglot tokenizer.

Only a semicolon ends a statement. Semicolons inside strings, quoted
identifiers and comments are ignored, because the tokenizer reads those as
part of the surrounding token or as comments.

Each statement is a slice of the original text, so it comes out unchanged.
Its comments are read from the text between its tokens, by position. sqlglot
also attaches comments to tokens, but it attaches comments that come before a
semicolon to the previous statement's semicolon, so that can't be used to
assign magic comments to statements.
"""

import re
from dataclasses import dataclass, field
from typing import List

from sqlglot import Token, TokenType
from sqlglot.errors import TokenError

from spetlr.exceptions import SpetlrInvalidSqlException
from spetlr.sqlparsing.dialect import SpetlrDatabricks

_COMMENT = re.compile(r"--([^\n]*)|/\*(.*?)\*/", re.DOTALL)

# Databricks notebooks separate cells with this comment.
# Earlier spetlr versions treated it as the end of a statement.
_CELL_SEPARATOR = re.compile(r"\s*COMMAND -+\s*")


@dataclass
class Comment:
    text: str
    """The comment without its -- or /* */ markers."""

    is_line_comment: bool

    tokens_before: int
    """The number of the statement's tokens that come before the comment."""


@dataclass
class SqlStatement:
    sql: str
    """The source text of the statement, including the leading whitespace and
    comments, and the semicolon at the end, if there is one."""

    tokens: List[Token] = field(default_factory=list)
    """The tokens of the statement, without the semicolon at the end."""

    comments: List[Comment] = field(default_factory=list)

    @property
    def has_code(self) -> bool:
        """True if the statement contains more than comments and whitespace."""
        return bool(self.tokens)


def tokenize(sql: str) -> List[Token]:
    try:
        return SpetlrDatabricks().tokenize(sql)
    except TokenError as e:
        raise SpetlrInvalidSqlException(f"Unable to read the sql: {e}") from e


def split_statements(sql: str) -> List[SqlStatement]:
    """Split the sql into statements at each semicolon.

    Text after the last semicolon is a statement of its own, unless it is only
    whitespace. A statement can consist of comments only."""
    statements = []
    start = 0
    current: List[Token] = []

    def _close(end: int):
        text = sql[start:end]
        if current or text.strip():
            statements.append(_make_statement(sql, start, end, current))

    for token in tokenize(sql):
        if token.token_type == TokenType.SEMICOLON:
            _close(token.end + 1)
            start = token.end + 1
            current = []
        else:
            current.append(token)
    _close(len(sql))

    for statement in statements:
        _check_cell_separators(statement)

    return statements


def _make_statement(sql: str, start: int, end: int, tokens: List[Token]):
    """Build the statement for sql[start:end] and read its comments
    from the gaps between its tokens."""
    comments = []
    gap_start = start
    for i, token in enumerate([*tokens, None]):
        gap_end = token.start if token is not None else end
        for match in _COMMENT.finditer(sql, gap_start, gap_end):
            line, block = match.groups()
            comments.append(
                Comment(
                    text=line if line is not None else block,
                    is_line_comment=line is not None,
                    tokens_before=i,
                )
            )
        if token is not None:
            gap_start = token.end + 1
    return SqlStatement(sql=sql[start:end], tokens=list(tokens), comments=comments)


def _check_cell_separators(statement: SqlStatement):
    """Notebook cell separators no longer end a statement.
    Point out where code relied on that, instead of letting spark fail
    on two statements run as one."""
    n_tokens = len(statement.tokens)
    for comment in statement.comments:
        if (
            comment.is_line_comment
            and 0 < comment.tokens_before < n_tokens
            and _CELL_SEPARATOR.fullmatch(comment.text)
        ):
            raise SpetlrInvalidSqlException(
                "The notebook cell separator '-- COMMAND ----------' no longer "
                "ends a sql statement. Add a semicolon (;) before it:\n"
                + statement.sql.strip()
            )
