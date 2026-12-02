import unittest

from pyspark.sql import types as T
from pyspark.testing import assertDataFrameEqual

from spetlr.etl.transformers import TimeZoneTransformer
from spetlr.spark import Spark


@unittest.skip(
    "TimeZoneTransformer is deprecated and spetlr no longer installs timezonefinder"
)
class TimeZoneTransformerTest(unittest.TestCase):
    def test_timezone_transformer(self):
        input_schema = T.StructType(
            [
                T.StructField("Latitude", T.DoubleType(), True),
                T.StructField("Longitude", T.DoubleType(), True),
            ]
        )

        input_data = [(51.519487, -0.083069), (55.6761, 12.5683)]

        input_df = Spark.get().createDataFrame(data=input_data, schema=input_schema)

        transformed_df = TimeZoneTransformer(
            latitude_col="Latitude",
            longitude_col="Longitude",
        ).process(input_df)

        expected_data = [
            (51.519487, -0.083069, "Europe/London"),
            (55.6761, 12.5683, "Europe/Copenhagen"),
        ]

        df_actual = transformed_df
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(expected_data, df_actual.schema),
        )

    def test_timezone_transformer_none(self):
        input_schema = T.StructType(
            [
                T.StructField("Latitude", T.DoubleType(), True),
                T.StructField("Longitude", T.DoubleType(), True),
            ]
        )

        input_data = [(None, -0.083069), (55.6761, None), (None, None)]

        input_df = Spark.get().createDataFrame(data=input_data, schema=input_schema)

        transformed_df = TimeZoneTransformer(
            latitude_col="Latitude",
            longitude_col="Longitude",
        ).process(input_df)

        transformed_data = [tuple(row) for row in transformed_df.collect()]

        expected_data = [
            (None, -0.083069, None),
            (55.6761, None, None),
            (None, None, None),
        ]

        self.assertEqual(
            first=transformed_data,
            second=expected_data,
        )
