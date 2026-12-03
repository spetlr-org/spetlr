"""Reversible masking of configurator placeholders in sql.

The configurator parses sql files before their {name} placeholders are
substituted. sqlglot can't parse placeholders, so each one is replaced by a
sentinel that is valid inside identifiers and strings, and put back afterwards.
"""

import re
from dataclasses import dataclass, field
from typing import Dict

from spetlr.exceptions.configurator_exceptions import (
    SpetlrConfiguratorInvalidSqlException,
)

SENTINEL_PREFIX = "__spetlr_ph_"

# Escaped braces are matched first, so that {{name}} is left alone.
_PLACEHOLDER = re.compile(r"\{\{|\}\}|\{(\w+)\}")


@dataclass
class MaskedSql:
    sql: str
    _originals: Dict[str, str] = field(default_factory=dict)

    def unmask(self, text: str) -> str:
        """Put the original placeholders back into a piece of masked sql."""
        if text is None or SENTINEL_PREFIX not in text:
            return text
        for sentinel, original in self._originals.items():
            text = text.replace(sentinel, original)
        return text


def mask(sql: str) -> MaskedSql:
    if SENTINEL_PREFIX in sql:
        raise SpetlrConfiguratorInvalidSqlException(
            f"The sql must not contain the reserved text {SENTINEL_PREFIX!r}."
        )

    sentinels: Dict[str, str] = {}

    def _replace(match: re.Match) -> str:
        name = match.group(1)
        if name is None:
            return match.group(0)
        if name not in sentinels:
            sentinels[name] = f"{SENTINEL_PREFIX}{len(sentinels)}__"
        return sentinels[name]

    masked = _PLACEHOLDER.sub(_replace, sql)
    return MaskedSql(
        masked, {sentinel: f"{{{name}}}" for name, sentinel in sentinels.items()}
    )
