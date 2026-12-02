"""
This function searches through .sql files and looks for statements to create tables
or databases:
https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-table-using
https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-schema
and returns a dictionary of configuration details.
"""

import importlib.resources
from pathlib import Path
from types import ModuleType
from typing import Dict, Union

from spetlr.configurator.sql.comments import _extract_comment_attributes
from spetlr.exceptions import SpetlrInvalidSqlException
from spetlr.exceptions.configurator_exceptions import (
    SpetlrConfiguratorInvalidSqlCommentsException,
    SpetlrConfiguratorInvalidSqlException,
)
from spetlr.sqlparsing.ddl import extract_details
from spetlr.sqlparsing.placeholders import mask
from spetlr.sqlparsing.split import split_statements


def _split(sql_code: str):
    masked = mask(sql_code)
    try:
        return masked, split_statements(masked.sql)
    except SpetlrInvalidSqlException as e:
        raise SpetlrConfiguratorInvalidSqlException(masked.unmask(str(e))) from e


def parse_sql_code_to_config(sql_code: str) -> Dict:
    details = {}

    masked, statements = _split(sql_code)
    for statement in statements:
        comment_attributes = _extract_comment_attributes(statement, masked)
        if "key" not in comment_attributes:
            # if no magic comments were used on the statement,
            # then there is nothing to configure here
            continue
        table_id = comment_attributes.pop("key")

        object_details = extract_details(statement, masked)

        for key in object_details:
            if key in comment_attributes:
                raise SpetlrConfiguratorInvalidSqlCommentsException(
                    f"Error for {key} in {table_id}, "
                    "The comments must not specify attributes, "
                    "that can be derived directly from the sql."
                )
        object_details.update(comment_attributes)
        details[table_id] = object_details
    return details


def parse_single_sql_statement(sql_code: str) -> dict:
    """Take a sinle sql statement, such as a create table statement,
    and break it down into its constituent parts, such as name, location and schema,
    which are returned as a dictionary.
    """
    masked, statements = _split(sql_code)
    # This will fail unless there is exactly one statement.
    # Comments after the last semicolon are not a statement.
    (statement,) = [s for s in statements if s.has_code]

    comment_attributes = _extract_comment_attributes(statement, masked)

    object_details = extract_details(statement, masked)

    comment_attributes.update(object_details)
    return comment_attributes


def _parse_sql_to_config(resource_path: Union[str, ModuleType]) -> Dict:
    details = {}
    for file_name in importlib.resources.contents(resource_path):
        extension = Path(file_name).suffix
        if not extension == ".sql":
            continue
        with importlib.resources.path(resource_path, file_name) as file_path:
            with open(file_path) as file:
                sql_code = file.read()
            try:
                details.update(parse_sql_code_to_config(sql_code))
            except SpetlrConfiguratorInvalidSqlException as e:
                raise SpetlrConfiguratorInvalidSqlException(
                    f"In {file_path}: {e}"
                ) from e
    return details
