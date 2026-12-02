import unittest

from pyspark.testing import assertSchemaEqual

from spetlr import Configurator
from spetlr.delta import DbHandle, DeltaHandle
from spetlr.schema_manager import SchemaManager
from spetlr.spark import Spark
from spetlr.sql import SqlExecutor
from tests.cluster.delta import variant


class VariantTableTests(unittest.TestCase):
    """VARIANT columns declared in configurator sql must work end to end:
    the configurator parses the schema, the table is created from the sql,
    and data written through a DeltaHandle can be read back.
    Also test the new timestamp_ntz type."""

    @classmethod
    def setUpClass(cls) -> None:
        c = Configurator()
        c.clear_all_configurations()
        c.add_sql_resource_path(variant)
        c.set_debug()
        SchemaManager().clear_all_configurations()

        DbHandle.from_tc("VariantDb").drop_cascade()
        SqlExecutor(base_module=variant).execute_sql_file("*")

    @classmethod
    def tearDownClass(cls) -> None:
        DbHandle.from_tc("VariantDb").drop_cascade()

    def test_01_configured_schema_matches_table(self):
        configured = SchemaManager().get_schema("VariantTable")
        actual = Spark.get().table(Configurator().table_name("VariantTable")).schema

        assertSchemaEqual(actual, configured)

    def test_02_write_and_read_variant_data(self):
        dh = DeltaHandle.from_tc("VariantTable")
        df = Spark.get().sql("""
            SELECT
              1 AS id,
              parse_json('{"a": 1, "b": "x"}') AS payload,
              named_struct('label', 'l1', 'extra', parse_json('[1, 2]')) AS nested,
              array(parse_json('true'), parse_json('null')) AS items,
              CAST('2026-12-02 10:00:00' AS TIMESTAMP_NTZ) AS loaded_at
            """)
        dh.append(df)

        row = (
            dh.read()
            .selectExpr(
                "id",
                "variant_get(payload, '$.a', 'int') AS a",
                "variant_get(payload, '$.b', 'string') AS b",
                "variant_get(nested.extra, '$[1]', 'int') AS second",
                "size(items) AS n_items",
            )
            .collect()[0]
        )
        self.assertEqual(
            (row.id, row.a, row.b, row.second, row.n_items), (1, 1, "x", 2, 2)
        )
