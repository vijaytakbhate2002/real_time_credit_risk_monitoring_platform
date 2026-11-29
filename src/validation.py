from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType

from src.base_stream import BaseKafkaStream
from src.config import ValidationStreamConfig
from src.schema import (
    ALL_FEATURE_COLUMNS,
    FEATURE_SCHEMA,
    FieldRule,
    build_event_envelope_schema,
)

logger = logging.getLogger(__name__)

_SPARK_TO_PYTHON: dict[type, type] = {
    DoubleType: float,
    IntegerType: int,
    StringType: str,
}


@dataclass
class ValidationResult:
    """Outcome of validating a single request payload."""

    is_valid: bool
    data: dict[str, Any] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


class RequestValidator:
    """Validates a single JSON dict against the CreditFlow feature schema."""

    def __init__(self, schema: dict[str, FieldRule] = FEATURE_SCHEMA) -> None:
        self._schema = schema

    def validate(self, payload: dict[str, Any]) -> ValidationResult:
        data = dict(payload)
        errors: list[str] = []

        for field_name, rule in self._schema.items():
            value = data.get(field_name)

            if value is None and rule.nullable and rule.default is not None:
                data[field_name] = rule.default
                value = rule.default

            if value is None and not rule.nullable:
                errors.append(f"[{field_name}] required field is missing or null")
                continue

            if value is not None:
                value, type_error = self._coerce(field_name, value, rule)
                if type_error:
                    errors.append(type_error)
                    continue
                data[field_name] = value

            if value is not None and rule.allowed_values:
                if str(value) not in rule.allowed_values:
                    errors.append(
                        f"[{field_name}] '{value}' not in allowed values "
                        f"{sorted(rule.allowed_values)}"
                    )

            if value is not None and rule.min_value is not None:
                if float(value) < rule.min_value:
                    errors.append(f"[{field_name}] {value} < min({rule.min_value})")

            if value is not None and rule.max_value is not None:
                if float(value) > rule.max_value:
                    errors.append(f"[{field_name}] {value} > max({rule.max_value})")

        if errors:
            return ValidationResult(is_valid=False, errors=errors)
        return ValidationResult(is_valid=True, data=data)

    def _coerce(
        self,
        field_name: str,
        value: Any,
        rule: FieldRule,
    ) -> tuple[Any, str | None]:
        python_type = _SPARK_TO_PYTHON.get(type(rule.spark_type))
        if python_type is None:
            return value, None

        try:
            return python_type(value), None
        except (ValueError, TypeError):
            return None, f"[{field_name}] cannot cast '{value}' to {python_type.__name__}"


class BatchValidator:
    """Validates a PySpark DataFrame batch against FEATURE_SCHEMA."""

    def __init__(self, schema: dict[str, FieldRule] = FEATURE_SCHEMA) -> None:
        self._schema = schema

    def validate_batch(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        prepared = self._prepare_columns(df)
        error_exprs = self._build_error_expressions()

        checked = prepared.withColumn(
            "validation_errors",
            F.array_compact(F.array(*error_exprs)),
        )
        valid_df = checked.filter(F.size("validation_errors") == 0).drop("validation_errors")
        invalid_df = checked.filter(F.size("validation_errors") > 0)
        return valid_df, invalid_df

    def _prepare_columns(self, df: DataFrame) -> DataFrame:
        existing = set(df.columns)
        prepared = df
        for name, rule in self._schema.items():
            col_expr = F.col(name).cast(rule.spark_type) if name in existing else F.lit(None).cast(rule.spark_type)
            if rule.nullable and rule.default is not None:
                col_expr = F.coalesce(col_expr, F.lit(rule.default).cast(rule.spark_type))
            prepared = prepared.withColumn(name, col_expr)
        return prepared

    def _build_error_expressions(self) -> list[Column]:
        errors: list[Column] = [
            F.when(
                F.col("application_id").isNull() | (F.trim(F.col("application_id")) == ""),
                F.lit("[application_id] required field is missing or empty"),
            )
        ]

        for name, rule in self._schema.items():
            col_ref = F.col(name)
            if not rule.nullable:
                errors.append(F.when(col_ref.isNull(), F.lit(f"[{name}] required field is null")))
            if rule.allowed_values:
                allowed = sorted(rule.allowed_values)
                errors.append(
                    F.when(
                        col_ref.isNotNull() & ~col_ref.cast("string").isin(allowed),
                        F.lit(f"[{name}] value not in allowed set"),
                    )
                )
            if rule.min_value is not None:
                errors.append(
                    F.when(
                        col_ref.isNotNull() & (col_ref.cast("double") < float(rule.min_value)),
                        F.lit(f"[{name}] below min({rule.min_value})"),
                    )
                )
            if rule.max_value is not None:
                errors.append(
                    F.when(
                        col_ref.isNotNull() & (col_ref.cast("double") > float(rule.max_value)),
                        F.lit(f"[{name}] above max({rule.max_value})"),
                    )
                )
        return errors


def validate_batch(
    df: DataFrame,
    schema: dict[str, FieldRule] = FEATURE_SCHEMA,
) -> tuple[DataFrame, DataFrame]:
    """Shared batch validation entrypoint returning (valid_df, invalid_df)."""
    return BatchValidator(schema=schema).validate_batch(df)


class ValidationStream(BaseKafkaStream):
    """Consumes raw application events and publishes validated events to Kafka."""

    def __init__(
        self,
        spark: SparkSession,
        config: ValidationStreamConfig | None = None,
        validator: BatchValidator | None = None,
    ) -> None:
        cfg = config or ValidationStreamConfig.from_env()
        super().__init__(
            spark=spark,
            kafka_config=cfg.kafka,
            source_topic=cfg.kafka.raw_topic,
            consumer_group=cfg.kafka.validator_group,
            checkpoint_location=cfg.checkpoint_location,
            trigger_interval_seconds=cfg.trigger_interval_seconds,
            query_name=cfg.query_name,
        )
        self._config = cfg
        self._validator = validator or BatchValidator()

    def build_input_stream(self) -> DataFrame:
        raw_df = self.read_kafka_stream()
        parsed_df = self.parse_json_payload(raw_df, build_event_envelope_schema())
        return parsed_df.select(
            F.col("parsed.application_id").alias("application_id"),
            F.coalesce(
                F.col("parsed.event_timestamp"),
                F.date_format(F.col("kafka_timestamp"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
            ).alias("event_timestamp"),
            *[F.col(f"parsed.input_features.{col_name}").alias(col_name) for col_name in ALL_FEATURE_COLUMNS],
        )

    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        batch_df.cache()
        try:
            received_count = batch_df.count()
            valid_df, invalid_df = self._validator.validate_batch(batch_df)
            valid_count = valid_df.count()
            rejected_count = received_count - valid_count

            if valid_count > 0:
                enriched_valid = valid_df.withColumn(
                    "validated_at",
                    F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
                )
                payload_columns = ["application_id", "event_timestamp", "validated_at", *ALL_FEATURE_COLUMNS]
                kafka_df = enriched_valid.select(
                    F.col("application_id").cast("string").alias("key"),
                    F.to_json(F.struct(*payload_columns)).alias("value"),
                )
                (
                    kafka_df.write.format("kafka")
                    .option("kafka.bootstrap.servers", self._config.kafka.bootstrap_servers)
                    .option("topic", self._config.kafka.validated_topic)
                    .option("kafka.acks", self._config.kafka.producer_acks)
                    .save()
                )

            if rejected_count > 0:
                logger.warning(
                    "Validation batch_id=%s skipped %s invalid records (dead-letter flow disabled)",
                    batch_id,
                    rejected_count,
                )

            logger.info(
                "Validation batch_id=%s received=%s valid=%s rejected=%s topic=%s",
                batch_id,
                received_count,
                valid_count,
                rejected_count,
                self._config.kafka.validated_topic,
            )
        finally:
            batch_df.unpersist()
