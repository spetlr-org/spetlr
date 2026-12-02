import unittest
from typing import List

from pyspark.testing import assertDataFrameEqual

from spetlr import Configurator
from spetlr.delta import DbHandle, DeltaHandle
from spetlr.etl.loaders import SimpleLoader
from spetlr.utils import DataframeCreator

from tests.cluster.delta import extras
from tests.cluster.delta.SparkExecutor import SparkSqlExecutor


class SimpleLoaderUpsertTests(unittest.TestCase):
    target_id = "UpsertLoaderDummy"

    join_cols = ["col1", "col2"]

    data1 = [
        (5, 6, "foo"),
        (7, 8, "bar"),
    ]
    data2 = [
        (1, 2, "baz"),
    ]
    data3 = [(5, 6, "boo"), (5, 7, "spam")]
    # data5 is the merge result of data2 + data3 + data4
    data4 = [(1, 2, "baz"), (5, 6, "boo"), (5, 7, "spam"), (7, 8, "bar")]

    dummy_columns: List[str] = ["col1", "col2", "col3"]

    dummy_schema = None
    target_dh_dummy: DeltaHandle = None

    @classmethod
    def setUpClass(cls) -> None:
        Configurator().add_resource_path(extras)
        Configurator().set_debug()

        cls.target_dh_dummy = DeltaHandle.from_tc("UpsertLoaderDummy")

        SparkSqlExecutor().execute_sql_file("upsertloader-test")

        cls.dummy_schema = cls.target_dh_dummy.read().schema

        # make sure target is empty
        df_empty = DataframeCreator.make_partial(cls.dummy_schema, [], [])
        cls.target_dh_dummy.overwrite(df_empty)

    @classmethod
    def tearDownClass(cls) -> None:
        DbHandle.from_tc("UpsertLoaderDb").drop_cascade()

    def test_01_can_perform_incremental_on_empty(self):
        loader = SimpleLoader(
            handle=self.target_dh_dummy, mode="upsert", join_cols=self.join_cols
        )

        df_source = DataframeCreator.make_partial(
            self.dummy_schema, self.dummy_columns, self.data1
        )

        loader.save(df_source)
        df_actual = self.target_dh_dummy.read()
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(self.data1, df_actual.schema),
        )

    def test_02_can_perform_incremental_append(self):
        """The target table is already filled from before."""
        existing_rows = self.target_dh_dummy.read().collect()
        self.assertEqual(2, len(existing_rows))

        loader = SimpleLoader(
            handle=self.target_dh_dummy, mode="upsert", join_cols=self.join_cols
        )

        df_source = DataframeCreator.make_partial(
            self.dummy_schema, self.dummy_columns, self.data2
        )

        loader.save(df_source)

        df_actual = self.target_dh_dummy.read()
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(
                self.data1 + self.data2, df_actual.schema
            ),
        )

    def test_03_can_perform_merge(self):
        """The target table is already filled from before."""
        existing_rows = self.target_dh_dummy.read().collect()
        self.assertEqual(3, len(existing_rows))

        loader = SimpleLoader(
            handle=self.target_dh_dummy, mode="upsert", join_cols=self.join_cols
        )

        df_source = DataframeCreator.make_partial(
            self.dummy_schema, self.dummy_columns, self.data3
        )

        loader.save(df_source)

        df_actual = self.target_dh_dummy.read()
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(self.data4, df_actual.schema),
        )
