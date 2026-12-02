import unittest

from pyspark.testing import assertSchemaEqual

from spetlr.etl import Orchestrator
from spetlr.etl.extractors import SimpleExtractor
from spetlr.etl.loaders import SimpleLoader
from spetlr.etl.transformers import UnionTransformer
from spetlr.spark import Spark
from spetlr.testutils import TestHandle


class MergeDfIntoTargetTest(unittest.TestCase):
    def test_01_union(self):
        schema = "i integer, s string"

        th1 = TestHandle(provides=Spark.get().createDataFrame([(1, "a")], schema))
        th2 = TestHandle(provides=Spark.get().createDataFrame([(1, "a")], schema))

        th3 = TestHandle()

        o = Orchestrator()
        o.extract_from(SimpleExtractor(th1, "th1"))
        o.extract_from(SimpleExtractor(th2, "th2"))
        o.transform_with(UnionTransformer())
        o.load_into(SimpleLoader(th3))
        o.execute()

        assertSchemaEqual(th1.provides.schema, th3.overwritten.schema)
