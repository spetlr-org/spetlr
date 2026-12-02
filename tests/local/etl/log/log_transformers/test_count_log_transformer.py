import unittest

from pyspark.sql.types import IntegerType, StructField, StructType
from pyspark.testing import assertDataFrameEqual

from spetlr.etl.log.log_transformers import CountLogTransformer
from spetlr.utils import DataframeCreator


class TestCountLogTransformer(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        schema = StructType(
            [
                StructField("col_1", IntegerType(), True),
                StructField("col_2", IntegerType(), True),
                StructField("col_3", IntegerType(), True),
            ]
        )

        data_1 = [
            (1, 1, 1),
            (2, 2, 2),
            (3, 3, 3),
            (4, 4, 4),
            (5, 5, 5),
        ]

        data_2 = [
            (1, 1, 1),
            (2, 2, 2),
            (3, 3, 3),
        ]

        df_1 = DataframeCreator.make(schema, data_1)
        df_2 = DataframeCreator.make(schema, data_2)

        cls.dataset = {"df_1": df_1, "df_2": df_2}

    def test_log_01(self) -> None:
        df = CountLogTransformer(log_name="test_log_name").log(self.dataset["df_1"])

        df_actual = df.select("Count")
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame([(5,)], df_actual.schema),
        )

    def test_log_many_02(self) -> None:
        df = CountLogTransformer(log_name="test_log_name").log_many(self.dataset)

        df_actual = df.select("Count", "DatasetInputKey")
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(
                [(5, "df_1"), (3, "df_2")], df_actual.schema
            ),
        )


if __name__ == "__main__":
    unittest.main()
