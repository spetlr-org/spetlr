import re
from typing import Dict

import yaml

from spetlr.sqlparsing.placeholders import MaskedSql
from spetlr.sqlparsing.split import SqlStatement

# A magic comment is a line comment like
#   -- spetlr.configurator key: MyTable
# The text after the prefix is a line of yaml.
_magic_comment_start = "spetlr.configurator "
_magic_comment_start_re = re.compile(re.escape(_magic_comment_start), re.IGNORECASE)


def _extract_comment_attributes(stmt: SqlStatement, masked: MaskedSql) -> Dict:
    collected_lines = []
    for comment in stmt.comments:
        if not comment.is_line_comment:
            continue
        val = masked.unmask(comment.text).strip()
        if not _magic_comment_start_re.match(val):
            continue
        collected_lines.append(val[len(_magic_comment_start) :])
    yaml_document = "\n".join(collected_lines)
    return yaml.load(yaml_document, Loader=yaml.FullLoader) or {}
