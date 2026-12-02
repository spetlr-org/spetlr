import json
import unittest
from datetime import datetime, timedelta, timezone

from pyspark.sql.types import (
    BinaryType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.testing import assertDataFrameEqual

from spetlr.orchestrators.eh2bronze.EhToDeltaBronzeTransformer import (
    EhToDeltaBronzeTransformer,
)
from spetlr.spark import Spark
from spetlr.testutils import TestHandle
from spetlr.utils import DataframeCreator


def dt_utc(*args, **kwargs) -> datetime:
    return datetime(*args, tzinfo=timezone.utc, **kwargs)


class EhtoDeltaTransformerUnitTests(unittest.TestCase):
    _target_schema = StructType(
        [
            StructField("EventhubRowId", LongType(), True),
            StructField("BodyId", LongType(), True),
            StructField("Body", StringType(), True),
            StructField("EnqueuedTimestamp", TimestampType(), True),
            StructField("StreamingTime", TimestampType(), True),
            StructField("SequenceNumber", LongType(), True),
            StructField("Offset", StringType(), True),
            StructField("SystemProperties", StringType(), True),
            StructField("Properties", StringType(), True),
            StructField("pdate", TimestampType(), True),
        ]
    )

    _target_cols = [
        "EventhubRowId",
        "BodyId",
        "Body",
        "EnqueuedTimestamp",
        "StreamingTime",
        "SequenceNumber",
        "Offset",
        "SystemProperties",
        "Properties",
        "pdate",
    ]

    _capture_eventhub_output_schema = StructType(
        [
            StructField("SequenceNumber", LongType(), True),
            StructField("Offset", StringType(), True),
            StructField("SystemProperties", StringType(), True),
            StructField("Properties", StringType(), True),
            StructField("Body", BinaryType(), True),
            StructField("pdate", TimestampType(), True),
            StructField("EnqueuedTimestamp", TimestampType(), True),
        ]
    )

    def test_01(self):
        test_handle = TestHandle(
            provides=DataframeCreator.make_partial(
                self._target_schema, self._target_cols, []
            )
        )

        df_in = Spark.get().createDataFrame(
            [
                (
                    22222,
                    "OffsetTest",
                    "SystemPropertiesTest",
                    "PropertiesTest",
                    json.dumps(
                        {
                            "id": "1234",
                            "name": "John",
                        }
                    ).encode(
                        "utf-8"
                    ),  # Body
                    dt_utc(2021, 10, 31, 0, 0, 0),  # pdate
                    dt_utc(2021, 10, 31, 0, 0, 0),  # EnqueuedTimestamp
                ),
            ],
            self._capture_eventhub_output_schema,
        )

        expected = [
            (
                298587303917952901,  # EventhubRowId
                146072039196263699,  # BodyId
                json.dumps(  # Body (as string)
                    {
                        "id": "1234",
                        "name": "John",
                    }
                ),
                dt_utc(2021, 10, 31, 0, 0, 0),  # EnqueuedTimestamp
                22222,
                "OffsetTest",
                "SystemPropertiesTest",
                "PropertiesTest",
                dt_utc(2021, 10, 31, 0, 0, 0),  # pdate
            ),
        ]

        df_result = EhToDeltaBronzeTransformer(test_handle).process(df_in)

        # Assert on all column except streaming time
        df_actual = df_result.select(
            "EventhubRowId",
            "BodyId",
            "Body",
            "EnqueuedTimestamp",
            "SequenceNumber",
            "Offset",
            "SystemProperties",
            "Properties",
            "pdate",
        )
        assertDataFrameEqual(
            df_actual,
            df_actual.sparkSession.createDataFrame(expected, df_actual.schema),
        )

        # The streaming is tested assuming that the time of the transformation
        # was less than 5 min ago
        test_time = datetime.now(timezone.utc)
        self.assertLess(
            test_time
            - df_result.collect()[0]["StreamingTime"].replace(tzinfo=timezone.utc),
            timedelta(minutes=5),
        )
