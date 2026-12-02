import unittest

import pyspark.sql.types as T
from pyspark.testing import assertDataFrameEqual

from spetlr.etl.transformers import DropColumnsTransformer
from spetlr.spark import Spark


class TestDropColumnsTransformer(unittest.TestCase):
    def test_drop_columns_transformer(self):
        inputSchema = T.StructType(
            [
                T.StructField("id", T.LongType(), True),
                T.StructField("text1", T.StringType(), True),
                T.StructField("text2", T.StringType(), True),
            ]
        )

        inputData = [
            (
                1,
                "text1",
                "text2",
            ),
        ]

        df_input = Spark.get().createDataFrame(data=inputData, schema=inputSchema)

        expectedData = [
            (1,),
        ]

        df_transformed = DropColumnsTransformer(columnList=["text1", "text2"]).process(
            df_input
        )
        df_actual = df_transformed
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(expectedData, df_actual.schema),
        )
