from __future__ import annotations

import logging
import time

from pyspark.sql import SparkSession

from src.base_stream import BaseKafkaStream
from src.compute import ComputeStream
from src.config import PipelineConfig, SparkConfig
from src.db_store import DataStoreStream, PostgresStore
from src.serving import RedisAnalyticsStore
from src.validation import ValidationStream

logger = logging.getLogger(__name__)


class SparkSessionFactory:
    """Creates configured SparkSession instances for Structured Streaming."""

    @staticmethod
    def build(config: SparkConfig | None = None) -> SparkSession:
        cfg = config or SparkConfig.from_env()
        builder = (
            SparkSession.builder.appName(cfg.app_name)
            .master(cfg.master)
            .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        )
        if cfg.packages:
            builder = builder.config("spark.jars.packages", cfg.packages)

        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel(cfg.log_level)
        return spark


class CreditFlowPipeline:
    """Supervises the Validation, Data Store, and Compute PySpark streams."""

    def __init__(
        self,
        config: PipelineConfig | None = None,
        spark: SparkSession | None = None,
        postgres_store: PostgresStore | None = None,
        redis_store: RedisAnalyticsStore | None = None,
    ) -> None:
        self._config = config or PipelineConfig.from_env()
        self._owns_spark = spark is None
        self._spark = spark
        self._postgres_store = postgres_store or PostgresStore(self._config.postgres)
        self._redis_store = redis_store or RedisAnalyticsStore(self._config.redis)
        self._streams: dict[str, BaseKafkaStream] = {}
        self._running = False

    def _ensure_spark(self) -> SparkSession:
        if self._spark is None:
            self._spark = SparkSessionFactory.build(self._config.spark)
        return self._spark

    def start(self) -> None:
        spark = self._ensure_spark()
        self._postgres_store.ensure_schema()

        validation_stream = ValidationStream(spark=spark, config=self._config.validation)
        data_store_stream = DataStoreStream(
            spark=spark,
            config=self._config.data_store,
            store=self._postgres_store,
        )
        compute_stream = ComputeStream(
            spark=spark,
            config=self._config.compute,
            serving_store=self._redis_store,
        )

        self._streams = {
            validation_stream.query_name: validation_stream,
            data_store_stream.query_name: data_store_stream,
            compute_stream.query_name: compute_stream,
        }

        validation_stream.start()
        logger.info("Warming up validation stream for %ss", self._config.warmup_seconds)
        time.sleep(self._config.warmup_seconds)

        data_store_stream.start()
        compute_stream.start()
        self._running = True

    def run(self) -> None:
        self.start()
        spark = self._ensure_spark()
        restarts = 0

        try:
            while self._running:
                spark.streams.awaitAnyTermination()
                if not self._running:
                    break

                failed = self._find_failed_streams()
                if not failed:
                    break

                restarts += 1
                if restarts > self._config.max_restarts:
                    raise RuntimeError(
                        f"Exceeded max stream restarts ({self._config.max_restarts})"
                    )

                logger.warning(
                    "Restarting failed streams=%s attempt=%s/%s",
                    [s.query_name for s in failed],
                    restarts,
                    self._config.max_restarts,
                )
                time.sleep(self._config.restart_delay_seconds)
                for stream in failed:
                    stream.start()
        finally:
            self.stop()

    def _find_failed_streams(self) -> list[BaseKafkaStream]:
        failed: list[BaseKafkaStream] = []
        for stream in self._streams.values():
            query = stream.query
            if query is None or not query.isActive:
                exc = query.exception() if query is not None else None
                if exc is not None:
                    logger.error("Stream %s failed: %s", stream.query_name, exc)
                failed.append(stream)
        return failed

    def stop(self) -> None:
        self._running = False
        for stream in self._streams.values():
            try:
                stream.stop()
            except Exception:
                logger.exception("Error stopping stream %s", stream.query_name)

        if self._owns_spark and self._spark is not None:
            self._spark.stop()
            self._spark = None
