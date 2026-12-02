import uuid
import warnings
from typing import List, Union

from pyspark.sql import DataFrame
from pyspark.sql.streaming import DataStreamWriter

from spetlr.etl import Loader
from spetlr.exceptions import (
    InvalidStreamTriggerType,
    NeedTriggerTimeWhenProcessingType,
    SparkVersionNotSupportedForSpetlrStreaming,
    UnknownStreamOutputMode,
)
from spetlr.spark import Spark


class StreamLoader(Loader):
    def __init__(
        self,
        *,
        loader: Loader,
        checkpoint_path: str = None,
        options_dict: dict = None,
        trigger_type: str = "availablenow",
        trigger_time_seconds: int = None,
        outputmode: str = "update",
        query_name: str = None,
        await_termination: bool = False,
        dataset_input_keys: Union[str, List[str]] = None,
    ):
        """
        loader: A SPETLR Loader
        checkpoint_path: The location of the checkpoints.
            With Unity Catalog, use a path in a volume, such as
            /Volumes/<catalog>/<schema>/<volume>/checkpoints/<table_name>
            See: https://docs.databricks.com/structured-streaming/checkpoints.html
        trigger_type: The trigger type of the stream.
            See: https://docs.databricks.com/structured-streaming/triggers.html
        trigger_time: If the trigger has is "processingtime",
            it should have a trigger time associated
        outputmode: The streaming output mode: append, complete or update
            See: https://spark.apache.org/docs/3.1.1/api/python/reference/api
                /pyspark.sql.streaming.DataStreamWriter.outputMode.html
        query_name: The name of the stream query (defaults to an uuid)
        await_termination: If true, then waits for the termination of THIS query
            See: https://spark.apache.org/docs/3.1.1/api/python
                 /reference/api/pyspark.sql.streaming.StreamingQuery.awaitTermination.html


        """

        super().__init__(dataset_input_keys=dataset_input_keys)
        self._loader = loader
        self._options_dict = options_dict
        self._outputmode = outputmode
        self._trigger_type = trigger_type
        self._trigger_time_seconds = trigger_time_seconds
        self._query_name = query_name or str(
            uuid.uuid4().hex
        )  # Consider if this is smart?
        self._checkpoint_path = checkpoint_path
        self._await_termination = await_termination

        if Spark.version() < Spark.DATABRICKS_RUNTIME_10_4:
            raise SparkVersionNotSupportedForSpetlrStreaming()

        # Set checkpoint path always
        self._options_dict = self._options_dict or {}

        if "checkpointLocation" in self._options_dict:
            warnings.warn(
                "There was found a pre-existing checkpointLocation in the"
                "options dict. Overwrites the location with the \n"
                "provided location from checkpoint_path..."
            )

        self._options_dict["checkpointLocation"] = self._checkpoint_path

        # "continuous" is not available when using foreachBatch()
        # https://docs.databricks.com/structured-streaming/foreach.html#apply-additional-dataframe-operations

        if self._trigger_type not in {"availablenow", "once", "processingtime"}:
            raise InvalidStreamTriggerType()

        if (self._trigger_type == "processingtime") and (
            self._trigger_time_seconds is None
        ):
            raise NeedTriggerTimeWhenProcessingType()

        if self._outputmode not in {"complete", "append", "update"}:
            raise UnknownStreamOutputMode()

    def save(self, df: DataFrame) -> None:
        df_stream = (
            df.writeStream.options(**self._options_dict)
            .outputMode(self._outputmode)
            .queryName(self._query_name)
        )

        df_stream = self._add_trigger_type(df_stream)

        df_stream.foreachBatch(self._foreachbatch)

        query = df_stream.start()

        if self._await_termination:
            query.awaitTermination()

    def _foreachbatch(self, df: DataFrame, _: int = None):
        self._loader.save(df)

    def _add_trigger_type(self, writer: DataStreamWriter):
        if self._trigger_type == "availablenow":
            return writer.trigger(availableNow=True)
        elif self._trigger_type == "once":
            return writer.trigger(once=True)
        elif self._trigger_type == "processingtime":
            return writer.trigger(
                processingTime=f"{self._trigger_time_seconds} seconds",
            )
        else:
            raise ValueError("Unknown trigger type.")
