import unittest
from textwrap import dedent
from unittest.mock import patch

from pyspark.sql import types as t

from spetlr.schema_manager import SchemaManager, spark_schema
from spetlr.schema_manager.spark_schema import get_schema
from spetlr.sqlparsing import schema as sqlparsing_schema


class TestGetSchema(unittest.TestCase):
    def test_01_schema1(self):
        sql = dedent(r"""
            a int NOT
            NULL,
            b int COMMENT "really? is that it?",
            c string,
            cplx struct< -- irrelevant comment
                someId:string,
                QrCode:string,
                details:struct/* why?! */<id:string>,
                blabla : array< int >
                >,
            d timestamp,
            m map<int,string>,
            p decimal(10,3),
            final string,
            gen DATE GENERATED ALWAYS AS (CAST(d AS DATE))
            """)
        struct = get_schema(sql)
        self.assertEqual(
            t.StructType(
                [
                    t.StructField("a", t.IntegerType(), False),
                    t.StructField(
                        "b",
                        t.IntegerType(),
                        True,
                        metadata={"comment": "really? is that it?"},
                    ),
                    t.StructField("c", t.StringType(), True),
                    t.StructField(
                        "cplx",
                        t.StructType(
                            [
                                t.StructField("someId", t.StringType(), True),
                                t.StructField("QrCode", t.StringType(), True),
                                t.StructField(
                                    "details",
                                    t.StructType(
                                        [t.StructField("id", t.StringType(), True)]
                                    ),
                                    True,
                                ),
                                t.StructField(
                                    "blabla", t.ArrayType(t.IntegerType(), True), True
                                ),
                            ]
                        ),
                        True,
                    ),
                    t.StructField("d", t.TimestampType(), True),
                    t.StructField(
                        "m", t.MapType(t.IntegerType(), t.StringType(), True), True
                    ),
                    t.StructField("p", t.DecimalType(10, 3), True),
                    t.StructField("final", t.StringType(), True),
                    t.StructField("gen", t.DateType(), True),
                ]
            ).json(),
            struct.json(),
        )

    def test_02_variant(self):
        sql = dedent(r"""
            v variant NOT NULL COMMENT "raw payload",
            s struct<id:int, payload:variant>,
            a array<variant>,
            m map<string, VARIANT>
            """)
        struct = get_schema(sql)
        self.assertEqual(
            t.StructType(
                [
                    t.StructField(
                        "v",
                        t.VariantType(),
                        False,
                        metadata={"comment": "raw payload"},
                    ),
                    t.StructField(
                        "s",
                        t.StructType(
                            [
                                t.StructField("id", t.IntegerType(), True),
                                t.StructField("payload", t.VariantType(), True),
                            ]
                        ),
                        True,
                    ),
                    t.StructField("a", t.ArrayType(t.VariantType(), True), True),
                    t.StructField(
                        "m", t.MapType(t.StringType(), t.VariantType(), True), True
                    ),
                ]
            ).json(),
            struct.json(),
        )

    def test_03_timestamp_ntz(self):
        struct = get_schema("ts timestamp_ntz, tss array<TIMESTAMP_NTZ>")
        self.assertEqual(
            t.StructType(
                [
                    t.StructField("ts", t.TimestampNTZType(), True),
                    t.StructField("tss", t.ArrayType(t.TimestampNTZType(), True), True),
                ]
            ).json(),
            struct.json(),
        )

    def test_04_round_trip_through_sql(self):
        schema = t.StructType(
            [
                t.StructField("v", t.VariantType(), True),
                t.StructField(
                    "s",
                    t.StructType([t.StructField("payload", t.VariantType(), True)]),
                    True,
                ),
                t.StructField("a", t.ArrayType(t.VariantType(), True), True),
                t.StructField("ts", t.TimestampNTZType(), True),
            ]
        )
        sql = SchemaManager().struct_to_sql(schema)
        self.assertEqual(schema.json(), get_schema(sql).json())

    def test_05_type_missing_from_pyspark(self):
        # Simulate a pyspark version that has no VariantType.
        # Only variant columns should fail, other types must still parse.
        simple_types = dict(sqlparsing_schema._SIMPLE_TYPES)
        del simple_types["VARIANT"]
        with patch.object(sqlparsing_schema, "_SIMPLE_TYPES", simple_types):
            with self.assertRaisesRegex(NotImplementedError, "VariantType"):
                get_schema("v variant")
            self.assertEqual(
                t.StructType([t.StructField("a", t.IntegerType(), True)]).json(),
                get_schema("a int").json(),
            )

    def test_06_unknown_type(self):
        with self.assertRaisesRegex(NotImplementedError, "not implemented: FOO"):
            get_schema("a foo")

    def test_07_aliases_nullability_and_nested_comments(self):
        struct = get_schema(
            "(i integer NULL, l long, s short, b byte, r real, d dec(5,2), "
            "n numeric, st struct<x: int NOT NULL COMMENT 'inner'>)"
        )
        self.assertEqual(
            t.StructType(
                [
                    t.StructField("i", t.IntegerType(), True),
                    t.StructField("l", t.LongType(), True),
                    t.StructField("s", t.ShortType(), True),
                    t.StructField("b", t.ByteType(), True),
                    t.StructField("r", t.FloatType(), True),
                    t.StructField("d", t.DecimalType(5, 2), True),
                    t.StructField("n", t.DecimalType(), True),
                    t.StructField(
                        "st",
                        t.StructType(
                            [
                                t.StructField(
                                    "x",
                                    t.IntegerType(),
                                    False,
                                    metadata={"comment": "inner"},
                                )
                            ]
                        ),
                        True,
                    ),
                ]
            ).json(),
            struct.json(),
        )

    def test_08_invalid_schemas(self):
        with self.assertRaises(spark_schema.SchemaExtractionError):
            get_schema("a struct<b: foo>")
        with self.assertRaisesRegex(NotImplementedError, "INTERVAL"):
            get_schema("a interval")


if __name__ == "__main__":
    unittest.main()
