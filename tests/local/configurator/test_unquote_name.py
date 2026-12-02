import unittest

from spetlr.configurator.sql.utils import _unquote_name


class TestUnquoteName(unittest.TestCase):
    def test_unquote_name(self):
        cases = {
            # plain identifiers lose their backticks
            "`db`.`tbl`": "db.tbl",
            "`{DB}`.`tbl{ID}`": "{DB}.tbl{ID}",
            "{DB}.`tbl`": "{DB}.tbl",
            "`tbl`": "tbl",
            "cat.db.tbl": "cat.db.tbl",
            # path based names keep their backticks
            "delta.`/some/path`": "delta.`/some/path`",
            "delta.`{path}`": "delta.`{path}`",
            "DELTA.`{path}`": "DELTA.`{path}`",
            "parquet.`{MyVolume_path}/tbl1`": "parquet.`{MyVolume_path}/tbl1`",
            # names that need escaping keep their backticks
            "`my-db`.`tbl`": "`my-db`.tbl",
            "`db`.`a.b`": "db.`a.b`",
        }
        for name, expected in cases.items():
            with self.subTest(name=name):
                self.assertEqual(_unquote_name(name), expected)
