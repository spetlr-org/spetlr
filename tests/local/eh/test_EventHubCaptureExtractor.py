import json
import unittest
from datetime import datetime as dt
from datetime import timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import functions as f

from spetlr.eh.EventHubCaptureExtractor import EventHubCaptureExtractor
from spetlr.spark import Spark

utc = timezone.utc


class EventHubCaptureExtractorTests(unittest.TestCase):
    def test_breakup(self):
        eh = EventHubCaptureExtractor(
            path="/does/not/matter/since/unused", partitioning="ymdh"
        )
        parts = eh._break_into_partitioning_parts(
            dt(2020, 11, 30, 22, tzinfo=utc), dt(2022, 5, 3, 3, tzinfo=utc)
        )
        self.assertEqual(
            parts,
            [
                "y=2020/m=11/d=30/h=22/",
                "y=2020/m=11/d=30/h=23/",
                "y=2020/m=12/",
                "y=2021/",
                "y=2022/m=01/",
                "y=2022/m=02/",
                "y=2022/m=03/",
                "y=2022/m=04/",
                "y=2022/m=05/d=01/",
                "y=2022/m=05/d=02/",
                "y=2022/m=05/d=03/h=00/",
                "y=2022/m=05/d=03/h=01/",
                "y=2022/m=05/d=03/h=02/",
            ],
        )

    def test_open_interval(self):
        eh = EventHubCaptureExtractor(
            path="/does/not/matter/since/unused", partitioning="ymdh"
        )
        eh._now_utc = lambda: dt(2022, 5, 3, 3, tzinfo=utc)
        fp, tp = eh._validated_slice_arguments(dt(2020, 11, 30, 22, tzinfo=utc), None)

        self.assertEqual(tp, dt(2023, 1, 1, tzinfo=utc))

        parts = eh._break_into_partitioning_parts(fp, tp)
        self.assertEqual(
            parts,
            [
                "y=2020/m=11/d=30/h=22/",
                "y=2020/m=11/d=30/h=23/",
                "y=2020/m=12/",
                "y=2021/",
                "y=2022/",
            ],
        )


class EventHubCaptureExtractorColumnsTests(unittest.TestCase):
    def test_add_columns_from_file_path(self):
        # Local spark has no avro reader. Any file source has the _metadata column,
        # so json files in the capture folder layout are enough for this test.
        spark = Spark.get()
        with TemporaryDirectory() as tmp:
            part = Path(tmp) / "y=2022" / "m=09" / "d=23" / "h=02"
            part.mkdir(parents=True)
            row = {"Body": "payload", "EnqueuedTimeUtc": "9/23/2022 2:15:00 AM"}
            (part / "capture.json").write_text(json.dumps(row) + "\n")

            eh = EventHubCaptureExtractor(path=tmp, partitioning="ymdh")
            df = eh._add_columns(spark.read.format("json").load(tmp + "/y=2022"))
            result = df.select(
                "y",
                "m",
                "d",
                "h",
                f.unix_timestamp("pdate").alias("pdate"),
                f.unix_timestamp("EnqueuedTimestamp").alias("enqueued"),
            ).collect()

        self.assertEqual(len(result), 1)
        (res,) = result
        self.assertEqual((res.y, res.m, res.d, res.h), (2022, 9, 23, 2))
        self.assertEqual(res.pdate, int(dt(2022, 9, 23, 2, tzinfo=utc).timestamp()))
        self.assertIsNotNone(res.enqueued)
