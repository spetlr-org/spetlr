import unittest

import pyspark.sql.types as T
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from spetlr.etl.transformers import SelectAndCastColumnsTransformer
from spetlr.spark import Spark


class TestSelectAndCastColumnsTransformerNC(unittest.TestCase):
    def test_select_transformer(self):
        inputSchema = T.StructType(
            [
                T.StructField("id", T.IntegerType(), True),
                T.StructField("value", T.StringType(), True),
            ]
        )

        inputData = [
            (
                42,
                "data",
            )
        ]

        input_df = Spark.get().createDataFrame(data=inputData, schema=inputSchema)

        transformer_schema = T.StructType(
            [
                T.StructField("id", T.IntegerType(), True),
                T.StructField("value2", T.StringType(), True),
            ]
        )

        transformed_df = SelectAndCastColumnsTransformer(
            schema=transformer_schema
        ).process(input_df)

        expectedData = [
            (
                42,
                None,
            )
        ]

        assertSchemaEqual(transformed_df.schema, transformer_schema)
        df_actual = transformed_df
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(expectedData, df_actual.schema),
        )

    def test_cast_transformer(self):
        inputSchema = T.StructType(
            [
                T.StructField("id", T.IntegerType(), True),
                T.StructField("value", T.StringType(), True),
            ]
        )

        inputData = [
            (
                42,
                "data",
            )
        ]

        input_df = Spark.get().createDataFrame(data=inputData, schema=inputSchema)

        transformer_schema = T.StructType(
            [
                T.StructField("id", T.StringType(), True),
                T.StructField("value", T.StringType(), True),
            ]
        )

        transformed_df = SelectAndCastColumnsTransformer(
            schema=transformer_schema
        ).process(input_df)

        expectedData = [
            (
                "42",
                "data",
            )
        ]

        assertSchemaEqual(transformed_df.schema, transformer_schema)
        df_actual = transformed_df
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(expectedData, df_actual.schema),
        )


if __name__ == "__main__":
    unittest.main()
