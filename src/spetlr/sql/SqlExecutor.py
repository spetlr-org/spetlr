import re
from importlib import resources as ir
from pathlib import Path
from types import ModuleType
from typing import Dict, Optional, Union

from spetlr.configurator.configurator import Configurator
from spetlr.exceptions import SpetlrInvalidSqlException
from spetlr.schema_manager import SchemaManager
from spetlr.spark import Spark
from spetlr.sql import BaseExecutor
from spetlr.sqlparsing.split import split_statements


class SqlExecutor:
    def __init__(
        self,
        base_module: Union[str, ModuleType] = None,
        server: BaseExecutor = None,
        *,
        ignore_empty_folder: bool = False,
    ):
        """Class to pre-treat sql statements and execute them.
        Replacement sequenced related to the Configurator will be inserted before
        execution.
        Statements are split at each semicolon (;). Semicolons in strings,
        quoted names and comments don't count.
        Statements that contain only comments are skipped,
        since spark complains if given no actual sql code."""

        self.base_module = base_module
        self.server = server
        self.ignore_empty_folder = ignore_empty_folder

    def _wildcard_string_to_regexp(self, instr: str) -> str:
        # prepare file pattern:
        if instr.endswith(".sql"):
            instr = instr[:-4]

        instr = instr.replace("*", ".*")

        # the string end indicator will prevent us from matching the wrong files
        #  where a filename is also a prefix to another filename
        if not instr.endswith("$"):
            instr = instr + "$"

        return instr

    def get_statements(
        self,
        file_pattern: str,
        exclude_pattern: str = None,
        replacements: Dict[str, str] = None,
    ):
        """Return the statements of all matching sql files,
        with the replacements done."""
        for file_name, conts in self._get_raw_files(
            file_pattern=file_pattern, exclude_pattern=exclude_pattern
        ):
            try:
                statements = list(
                    self.chop_and_substitute(conts, replacements=replacements)
                )
            except SpetlrInvalidSqlException as e:
                raise SpetlrInvalidSqlException(f"In {file_name}: {e}") from e
            yield from statements

    def chop_and_substitute(
        self,
        raw_sql: str,
        replacements: Dict[str, str] = None,
    ):
        """given the raw contents of a sql file, break it down into statements
        and execute all substitutions."""
        if replacements is None:
            replacements = {}

        # prepare the full set of replacements
        schema_replacements = {
            f"{k}_schema": v
            for k, v in SchemaManager().get_all_spark_sql_schemas().items()
        }
        replacements = {
            **(Configurator().get_all_details()),
            **schema_replacements,
            **replacements,
        }

        sql_code = raw_sql.format(**replacements)

        for statement in split_statements(sql_code):
            # skip the statement unless it actually contains code.
            # spark.sql complains if you only give it comments
            if statement.has_code:
                yield statement.sql

    def _get_raw_contents(
        self,
        file_pattern: str,
        exclude_pattern: str = None,
    ):
        """Return the raw file contents to be parsed on to replacement parsing,
        based on the searched module, filepattern and exclude_pattern.
        Returns a generator of strings."""
        for _, contents in self._get_raw_files(file_pattern, exclude_pattern):
            yield contents

    def _get_raw_files(
        self,
        file_pattern: str,
        exclude_pattern: str = None,
    ):
        """Like _get_raw_contents, but yields (file name, contents) pairs."""

        # prepare arguments:
        file_pattern = self._wildcard_string_to_regexp(file_pattern)
        if exclude_pattern is not None:
            exclude_pattern = self._wildcard_string_to_regexp(exclude_pattern)

        found = False
        # loop the module contents and find matching files
        for file_name in ir.contents(self.base_module):
            extension = Path(file_name).suffix
            if extension not in [".sql"]:
                continue

            if not re.match(file_pattern, Path(file_name).stem):
                continue

            if exclude_pattern is not None and re.search(
                exclude_pattern, Path(file_name).stem
            ):
                continue

            found = True
            with ir.path(self.base_module, file_name) as file_path:
                with open(file_path) as file:
                    yield file_name, file.read()

        if not found and not self.ignore_empty_folder:
            raise ValueError(f"No matching .sql files found in '{self.base_module}'")

    def execute_sql_file(
        self,
        file_pattern: str,
        exclude_pattern: str = None,
        replacements: Optional[Dict[str, str]] = None,
    ):
        """Execute all statements of the matching sql files, in order."""

        executor = self.server or Spark.get()

        statement = None

        for statement in self.get_statements(
            file_pattern, exclude_pattern, replacements
        ):
            executor.sql(statement)

        if statement is None:
            print(
                f"WARNING: The sql file pattern {file_pattern} "
                "resulted in zero statements being executed"
            )
