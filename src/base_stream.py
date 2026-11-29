from __future__ import annotations

import logging
from abc import ABC, abstractmethod

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StructType

from src.config import KafkaConfig

logger = logging.getLogger(__name__)


class BaseKafkaStream(ABC):
    """Abstract base class for PySpark Structured Streaming Kafka consumers."""

    def __init__(
        self,
        spark: SparkSession,
        kafka_config: KafkaConfig,
        source_topic: str,
        consumer_group: str,
        checkpoint_location: str,
        trigger_interval_seconds: int,
        query_name: str,
    ) -> None:
        self._spark = spark
        self._kafka = kafka_config
        self._source_topic = source_topic
        self._consumer_group = consumer_group
        self._checkpoint_location = checkpoint_location
        self._trigger_interval_seconds = trigger_interval_seconds
        self._query_name = query_name
        self._query: StreamingQuery | None = None

    @property
    def query_name(self) -> str:
        return self._query_name

    @property
    def query(self) -> StreamingQuery | None:
        return self._query

    def read_kafka_stream(self) -> DataFrame:
        return (
            self._spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self._kafka.bootstrap_servers)
            .option("subscribe", self._source_topic)
            .option("startingOffsets", self._kafka.starting_offsets)
            .option("kafka.group.id", self._consumer_group)
            .option("failOnDataLoss", "false")
            .load()
        )

    @staticmethod
    def parse_json_payload(raw_df: DataFrame, schema: StructType) -> DataFrame:
        return (
            raw_df.selectExpr("CAST(value AS STRING) AS json_str", "timestamp AS kafka_timestamp")
            .select(
                F.from_json(F.col("json_str"), schema).alias("parsed"),
                F.col("kafka_timestamp"),
            )
            .filter(F.col("parsed").isNotNull())
        )

    @abstractmethod
    def build_input_stream(self) -> DataFrame:
        raise NotImplementedError

    @abstractmethod
    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        raise NotImplementedError

    def start(self) -> StreamingQuery:
        stream_df = self.build_input_stream()
        self._query = (
            stream_df.writeStream.queryName(self._query_name)
            .foreachBatch(self._safe_process_batch)
            .option("checkpointLocation", self._checkpoint_location)
            .trigger(processingTime=f"{self._trigger_interval_seconds} seconds")
            .start()
        )
        logger.info(
            "Started stream=%s topic=%s group=%s trigger=%ss",
            self._query_name,
            self._source_topic,
            self._consumer_group,
            self._trigger_interval_seconds,
        )
        return self._query

    def stop(self) -> None:
        if self._query is not None and self._query.isActive:
            self._query.stop()
            logger.info("Stopped stream=%s", self._query_name)

    def _safe_process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        self.process_batch(batch_df, batch_id)
