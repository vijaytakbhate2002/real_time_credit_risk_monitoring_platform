from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(key: str, default: str) -> str:
    return os.getenv(key, default)


def _env_int(key: str, default: int) -> int:
    return int(os.getenv(key, str(default)))


@dataclass(frozen=True)
class KafkaConfig:
    """Kafka connection, topic, and consumer group settings."""

    bootstrap_servers: str = "localhost:9092"
    raw_topic: str = "application-event-risk-monitoring"
    validated_topic: str = "validated-event"
    validator_group: str = "creditflow-validator"
    storage_group: str = "creditflow-storage"
    compute_group: str = "creditflow-compute"
    starting_offsets: str = "latest"
    producer_acks: str = "all"
    producer_retries: int = 3

    @property
    def consumer_group(self) -> str:
        return self.validator_group

    @classmethod
    def from_env(cls) -> KafkaConfig:
        return cls(
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            raw_topic=_env("KAFKA_RAW_TOPIC", "application-event-risk-monitoring"),
            validated_topic=_env("KAFKA_VALIDATED_TOPIC", "validated-event"),
            validator_group=_env("KAFKA_VALIDATOR_GROUP", "creditflow-validator"),
            storage_group=_env("KAFKA_STORAGE_GROUP", "creditflow-storage"),
            compute_group=_env("KAFKA_COMPUTE_GROUP", "creditflow-compute"),
            starting_offsets=_env("KAFKA_STARTING_OFFSETS", "latest"),
            producer_acks=_env("KAFKA_PRODUCER_ACKS", "all"),
            producer_retries=_env_int("KAFKA_PRODUCER_RETRIES", 3),
        )


@dataclass(frozen=True)
class PostgresConfig:
    """PostgreSQL connection settings."""

    host: str = "localhost"
    port: int = 5432
    database: str = "creditflow"
    user: str = "creditflow"
    password: str = "creditflow"

    @property
    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.database} "
            f"user={self.user} password={self.password}"
        )

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    @classmethod
    def from_env(cls) -> PostgresConfig:
        return cls(
            host=_env("POSTGRES_HOST", "localhost"),
            port=_env_int("POSTGRES_PORT", 5432),
            database=_env("POSTGRES_DB", "creditflow"),
            user=_env("POSTGRES_USER", "creditflow"),
            password=_env("POSTGRES_PASSWORD", "creditflow"),
        )


@dataclass(frozen=True)
class RedisConfig:
    """Redis serving layer settings."""

    host: str = "localhost"
    port: int = 6379
    db: int = 0
    password: str | None = None
    key_prefix: str = "creditflow"
    analytics_ttl_seconds: int = 86400
    history_limit: int = 100

    @classmethod
    def from_env(cls) -> RedisConfig:
        raw_pw = os.getenv("REDIS_PASSWORD")
        return cls(
            host=_env("REDIS_HOST", "localhost"),
            port=_env_int("REDIS_PORT", 6379),
            db=_env_int("REDIS_DB", 0),
            password=raw_pw if raw_pw else None,
            key_prefix=_env("REDIS_KEY_PREFIX", "creditflow"),
            analytics_ttl_seconds=_env_int("REDIS_ANALYTICS_TTL", 86400),
            history_limit=_env_int("REDIS_HISTORY_LIMIT", 100),
        )


@dataclass(frozen=True)
class SparkConfig:
    """Spark session settings."""

    app_name: str = "CreditFlow-Platform"
    master: str = "local[*]"
    log_level: str = "WARN"
    shuffle_partitions: int = 4
    kafka_package: str = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
    extra_packages: str = ""

    @property
    def packages(self) -> str:
        items = [pkg.strip() for pkg in (self.kafka_package, self.extra_packages) if pkg.strip()]
        return ",".join(items)

    @classmethod
    def from_env(cls) -> SparkConfig:
        return cls(
            app_name=_env("SPARK_APP_NAME", "CreditFlow-Platform"),
            master=_env("SPARK_MASTER", "local[*]"),
            log_level=_env("SPARK_LOG_LEVEL", "WARN"),
            shuffle_partitions=_env_int("SPARK_SHUFFLE_PARTITIONS", 4),
            kafka_package=_env(
                "SPARK_KAFKA_PACKAGE",
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
            ),
            extra_packages=_env("SPARK_EXTRA_PACKAGES", ""),
        )


@dataclass(frozen=True)
class ValidationStreamConfig:
    """Configuration for the Validation streaming query."""

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    checkpoint_location: str = "checkpoints/validation"
    trigger_interval_seconds: int = 10
    query_name: str = "validation_stream"

    @classmethod
    def from_env(cls, kafka: KafkaConfig | None = None) -> ValidationStreamConfig:
        return cls(
            kafka=kafka or KafkaConfig.from_env(),
            checkpoint_location=_env("VALIDATION_CHECKPOINT", "checkpoints/validation"),
            trigger_interval_seconds=_env_int("VALIDATION_TRIGGER_SECONDS", 10),
        )


@dataclass(frozen=True)
class DataStoreStreamConfig:
    """Configuration for the Data Store streaming query."""

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    postgres: PostgresConfig = field(default_factory=PostgresConfig)
    checkpoint_location: str = "checkpoints/data_store"
    trigger_interval_seconds: int = 30
    query_name: str = "data_store_stream"

    @classmethod
    def from_env(
        cls,
        kafka: KafkaConfig | None = None,
        postgres: PostgresConfig | None = None,
    ) -> DataStoreStreamConfig:
        return cls(
            kafka=kafka or KafkaConfig.from_env(),
            postgres=postgres or PostgresConfig.from_env(),
            checkpoint_location=_env("DATA_STORE_CHECKPOINT", "checkpoints/data_store"),
            trigger_interval_seconds=_env_int("DATA_STORE_TRIGGER_SECONDS", 30),
        )


@dataclass(frozen=True)
class ComputeStreamConfig:
    """Configuration for the Compute streaming query."""

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    redis: RedisConfig = field(default_factory=RedisConfig)
    checkpoint_location: str = "checkpoints/compute"
    state_store_location: str = "checkpoints/compute_state"
    trigger_interval_seconds: int = 30
    query_name: str = "compute_stream"
    revalidate_inline: bool = True

    @classmethod
    def from_env(
        cls,
        kafka: KafkaConfig | None = None,
        redis: RedisConfig | None = None,
    ) -> ComputeStreamConfig:
        return cls(
            kafka=kafka or KafkaConfig.from_env(),
            redis=redis or RedisConfig.from_env(),
            checkpoint_location=_env("COMPUTE_CHECKPOINT", "checkpoints/compute"),
            state_store_location=_env("COMPUTE_STATE_STORE", "checkpoints/compute_state"),
            trigger_interval_seconds=_env_int("COMPUTE_TRIGGER_SECONDS", 30),
            revalidate_inline=os.getenv("COMPUTE_REVALIDATE_INLINE", "true").lower() == "true",
        )


@dataclass(frozen=True)
class PipelineConfig:
    """Top-level configuration composing all platform components."""

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    postgres: PostgresConfig = field(default_factory=PostgresConfig)
    redis: RedisConfig = field(default_factory=RedisConfig)
    spark: SparkConfig = field(default_factory=SparkConfig)
    validation: ValidationStreamConfig = field(default_factory=ValidationStreamConfig)
    data_store: DataStoreStreamConfig = field(default_factory=DataStoreStreamConfig)
    compute: ComputeStreamConfig = field(default_factory=ComputeStreamConfig)
    warmup_seconds: int = 5
    restart_delay_seconds: int = 5
    max_restarts: int = 5

    @classmethod
    def from_env(cls) -> PipelineConfig:
        kafka = KafkaConfig.from_env()
        postgres = PostgresConfig.from_env()
        redis = RedisConfig.from_env()
        spark = SparkConfig.from_env()
        return cls(
            kafka=kafka,
            postgres=postgres,
            redis=redis,
            spark=spark,
            validation=ValidationStreamConfig.from_env(kafka=kafka),
            data_store=DataStoreStreamConfig.from_env(kafka=kafka, postgres=postgres),
            compute=ComputeStreamConfig.from_env(kafka=kafka, redis=redis),
            warmup_seconds=_env_int("PIPELINE_WARMUP_SECONDS", 5),
            restart_delay_seconds=_env_int("PIPELINE_RESTART_DELAY_SECONDS", 5),
            max_restarts=_env_int("PIPELINE_MAX_RESTARTS", 5),
        )
