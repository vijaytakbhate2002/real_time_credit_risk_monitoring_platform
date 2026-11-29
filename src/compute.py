from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.base_stream import BaseKafkaStream
from src.config import ComputeStreamConfig
from src.schema import build_validated_event_schema
from src.serving import RedisAnalyticsStore
from src.validation import BatchValidator

logger = logging.getLogger(__name__)


class CreditRiskETL:
    """PySpark ETL transformations and descriptive rule-based segmentation."""

    def __init__(self, validator: BatchValidator | None = None) -> None:
        self._validator = validator or BatchValidator()

    def transform(self, df: DataFrame, revalidate: bool = True) -> tuple[DataFrame, int]:
        rejected_count = 0
        working_df = df

        if revalidate:
            valid_df, invalid_df = self._validator.validate_batch(working_df)
            rejected_count = invalid_df.count()
            working_df = valid_df

        dedup_df = working_df.dropDuplicates(["application_id"])

        ext_sum = (
            F.coalesce(F.col("EXT_SOURCE_1"), F.lit(0.0))
            + F.coalesce(F.col("EXT_SOURCE_2"), F.lit(0.0))
            + F.coalesce(F.col("EXT_SOURCE_3"), F.lit(0.0))
        )
        ext_cnt = (
            F.when(F.col("EXT_SOURCE_1").isNotNull(), 1).otherwise(0)
            + F.when(F.col("EXT_SOURCE_2").isNotNull(), 1).otherwise(0)
            + F.when(F.col("EXT_SOURCE_3").isNotNull(), 1).otherwise(0)
        )

        enriched = (
            dedup_df.withColumn(
                "external_score_mean",
                F.when(ext_cnt > 0, F.round(ext_sum / ext_cnt, 4)).otherwise(F.lit(None).cast("double")),
            )
            .withColumn(
                "income_band",
                F.when(F.col("AMT_INCOME_TOTAL") < 100000, "Under 100k")
                .when(F.col("AMT_INCOME_TOTAL") < 200000, "100k - 200k")
                .when(F.col("AMT_INCOME_TOTAL") < 350000, "200k - 350k")
                .otherwise("350k+"),
            )
            .withColumn(
                "employment_status",
                F.when(F.col("DAYS_EMPLOYED") == 365243, "Pensioner / Non-Working")
                .when(F.col("DAYS_EMPLOYED") < 0, "Employed")
                .otherwise("Other"),
            )
            .withColumn(
                "enquiry_bucket",
                F.when(F.col("TOTAL_BUREAU_ENQUIRIES") == 0, "0")
                .when(F.col("TOTAL_BUREAU_ENQUIRIES") <= 2, "1-2")
                .when(F.col("TOTAL_BUREAU_ENQUIRIES") <= 5, "3-5")
                .otherwise("6+"),
            )
            .withColumn(
                "dpd_bucket",
                F.when(F.col("TOTAL_DPD_SOCIAL_CIRCLE") == 0, "0")
                .when(F.col("TOTAL_DPD_SOCIAL_CIRCLE") == 1, "1")
                .otherwise("2+"),
            )
            .withColumn(
                "rule_segment",
                F.when(
                    (F.col("TOTAL_DPD_SOCIAL_CIRCLE") >= 2)
                    | (
                        (F.col("TOTAL_BUREAU_ENQUIRIES") >= 6)
                        & (F.coalesce(F.col("DEBT_TO_INCOME"), F.lit(0.0)) >= 3.0)
                    ),
                    "High Delinquency / Multi-Enquiry Signal",
                )
                .when(
                    (F.coalesce(F.col("DEBT_TO_INCOME"), F.lit(0.0)) >= 3.5)
                    | (F.col("TOTAL_BUREAU_ENQUIRIES") >= 4)
                    | (F.col("TOTAL_DPD_SOCIAL_CIRCLE") == 1),
                    "Elevated Leverage & Enquiries",
                )
                .when(
                    (F.coalesce(F.col("DEBT_TO_INCOME"), F.lit(0.0)) >= 2.0)
                    | (
                        F.col("external_score_mean").isNotNull()
                        & (F.col("external_score_mean") < 0.4)
                    ),
                    "Moderate Burden",
                )
                .otherwise("Low Burden Profile"),
            )
        )
        return enriched, rejected_count


class CreditRiskAnalytics:
    """Pure PySpark aggregations powering the credit risk dashboard."""

    def compute(
        self,
        df: DataFrame,
        pipeline_status: dict[str, Any],
        trends: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        df.cache()
        try:
            overview = self._compute_overview(df, pipeline_status)
            product_analysis = self._compute_product_analysis(df)
            customer_segmentation = self._compute_customer_segmentation(df)
            portfolio_analytics = self._compute_portfolio_analytics(df, overview["total_applications"])

            return {
                "overview": overview,
                "product_analysis": product_analysis,
                "customer_segmentation": customer_segmentation,
                "portfolio_analytics": portfolio_analytics,
                "pipeline_status": pipeline_status,
                "trends": trends or [],
            }
        finally:
            df.unpersist()

    def _compute_overview(self, df: DataFrame, pipeline_status: dict[str, Any]) -> dict[str, Any]:
        row = df.agg(
            F.count("application_id").alias("total_applications"),
            F.coalesce(F.sum("AMT_CREDIT"), F.lit(0.0)).alias("total_requested_amount"),
            F.coalesce(F.avg("AMT_CREDIT"), F.lit(0.0)).alias("avg_requested_amount"),
            F.coalesce(F.avg("AMT_INCOME_TOTAL"), F.lit(0.0)).alias("avg_income"),
            F.coalesce(F.avg("AMT_ANNUITY"), F.lit(0.0)).alias("avg_annuity"),
            F.coalesce(F.avg("DEBT_TO_INCOME"), F.lit(0.0)).alias("avg_debt_to_income"),
        ).collect()[0]

        return {
            "total_applications": int(row["total_applications"]),
            "total_requested_amount": round(float(row["total_requested_amount"]), 2),
            "avg_requested_amount": round(float(row["avg_requested_amount"]), 2),
            "avg_income": round(float(row["avg_income"]), 2),
            "avg_annuity": round(float(row["avg_annuity"]), 2),
            "avg_debt_to_income": round(float(row["avg_debt_to_income"]), 4),
            "latest_batch_id": pipeline_status.get("batch_id"),
            "last_refresh": pipeline_status.get("last_refresh"),
        }

    def _compute_product_analysis(self, df: DataFrame) -> dict[str, Any]:
        by_contract = (
            df.groupBy("NAME_CONTRACT_TYPE")
            .agg(
                F.count("application_id").alias("applications"),
                F.round(F.sum("AMT_CREDIT"), 2).alias("total_requested_amount"),
                F.round(F.avg("AMT_CREDIT"), 2).alias("avg_requested_amount"),
                F.round(F.avg("AMT_ANNUITY"), 2).alias("avg_annuity"),
                F.round(F.avg("DEBT_TO_INCOME"), 4).alias("avg_dti"),
            )
            .orderBy(F.desc("applications"))
            .collect()
        )
        by_region = (
            df.groupBy("REGION_RATING_CLIENT")
            .agg(
                F.count("application_id").alias("applications"),
                F.round(F.sum("AMT_CREDIT"), 2).alias("total_requested_amount"),
                F.round(F.avg("AMT_CREDIT"), 2).alias("avg_requested_amount"),
            )
            .orderBy("REGION_RATING_CLIENT")
            .collect()
        )
        return {
            "by_contract_type": [
                {
                    "contract_type": r["NAME_CONTRACT_TYPE"],
                    "applications": int(r["applications"]),
                    "total_requested_amount": float(r["total_requested_amount"] or 0.0),
                    "avg_requested_amount": float(r["avg_requested_amount"] or 0.0),
                    "avg_annuity": float(r["avg_annuity"] or 0.0),
                    "avg_dti": float(r["avg_dti"] or 0.0),
                }
                for r in by_contract
            ],
            "by_region_rating": [
                {
                    "region_rating": int(r["REGION_RATING_CLIENT"]),
                    "applications": int(r["applications"]),
                    "total_requested_amount": float(r["total_requested_amount"] or 0.0),
                    "avg_requested_amount": float(r["avg_requested_amount"] or 0.0),
                }
                for r in by_region
            ],
        }

    def _compute_customer_segmentation(self, df: DataFrame) -> dict[str, Any]:
        income_bands = (
            df.groupBy("income_band")
            .agg(
                F.count("application_id").alias("applications"),
                F.round(F.sum("AMT_CREDIT"), 2).alias("total_requested_amount"),
                F.round(F.avg("AMT_CREDIT"), 2).alias("avg_requested_amount"),
            )
            .orderBy(F.desc("applications"))
            .collect()
        )
        employment_types = (
            df.groupBy("NAME_INCOME_TYPE", "employment_status")
            .agg(
                F.count("application_id").alias("applications"),
                F.round(F.avg("AMT_INCOME_TOTAL"), 2).alias("avg_income"),
                F.round(F.sum("AMT_CREDIT"), 2).alias("total_requested_amount"),
            )
            .orderBy(F.desc("applications"))
            .collect()
        )
        enquiry_dist = (
            df.groupBy("enquiry_bucket")
            .agg(F.count("application_id").alias("applications"))
            .orderBy("enquiry_bucket")
            .collect()
        )
        dpd_dist = (
            df.groupBy("dpd_bucket")
            .agg(F.count("application_id").alias("applications"))
            .orderBy("dpd_bucket")
            .collect()
        )
        return {
            "income_bands": [
                {
                    "band": r["income_band"],
                    "applications": int(r["applications"]),
                    "total_requested_amount": float(r["total_requested_amount"] or 0.0),
                    "avg_requested_amount": float(r["avg_requested_amount"] or 0.0),
                }
                for r in income_bands
            ],
            "employment_types": [
                {
                    "income_type": r["NAME_INCOME_TYPE"],
                    "employment_status": r["employment_status"],
                    "applications": int(r["applications"]),
                    "avg_income": float(r["avg_income"] or 0.0),
                    "total_requested_amount": float(r["total_requested_amount"] or 0.0),
                }
                for r in employment_types
            ],
            "enquiry_distribution": [
                {"bucket": r["enquiry_bucket"], "applications": int(r["applications"])}
                for r in enquiry_dist
            ],
            "dpd_distribution": [
                {"bucket": r["dpd_bucket"], "applications": int(r["applications"])}
                for r in dpd_dist
            ],
        }

    def _compute_portfolio_analytics(self, df: DataFrame, total_apps: int) -> dict[str, Any]:
        segments = (
            df.groupBy("rule_segment")
            .agg(
                F.count("application_id").alias("applications"),
                F.round(F.sum("AMT_CREDIT"), 2).alias("total_exposure"),
                F.round(F.avg("AMT_CREDIT"), 2).alias("avg_exposure"),
                F.round(F.avg("DEBT_TO_INCOME"), 4).alias("avg_dti"),
                F.round(F.avg("external_score_mean"), 4).alias("avg_ext_score"),
            )
            .orderBy(F.desc("total_exposure"))
            .collect()
        )
        occupations = (
            df.fillna({"OCCUPATION_TYPE": "Not Disclosed"})
            .groupBy("OCCUPATION_TYPE")
            .agg(
                F.count("application_id").alias("applications"),
                F.round(F.sum("AMT_CREDIT"), 2).alias("total_exposure"),
            )
            .orderBy(F.desc("total_exposure"))
            .limit(10)
            .collect()
        )
        return {
            "segment_summary": [
                {
                    "segment": r["rule_segment"],
                    "applications": int(r["applications"]),
                    "share_pct": round((int(r["applications"]) / total_apps) * 100, 2) if total_apps else 0.0,
                    "total_exposure": float(r["total_exposure"] or 0.0),
                    "avg_exposure": float(r["avg_exposure"] or 0.0),
                    "avg_dti": float(r["avg_dti"] or 0.0),
                    "avg_ext_score": float(r["avg_ext_score"]) if r["avg_ext_score"] is not None else None,
                }
                for r in segments
            ],
            "top_occupations": [
                {
                    "occupation": r["OCCUPATION_TYPE"],
                    "applications": int(r["applications"]),
                    "total_exposure": float(r["total_exposure"] or 0.0),
                }
                for r in occupations
            ],
        }


class ComputeStream(BaseKafkaStream):
    """Consumes validated events, runs PySpark ETL and analytics, and publishes to Redis."""

    def __init__(
        self,
        spark: SparkSession,
        config: ComputeStreamConfig | None = None,
        etl: CreditRiskETL | None = None,
        analytics: CreditRiskAnalytics | None = None,
        serving_store: RedisAnalyticsStore | None = None,
    ) -> None:
        cfg = config or ComputeStreamConfig.from_env()
        super().__init__(
            spark=spark,
            kafka_config=cfg.kafka,
            source_topic=cfg.kafka.validated_topic,
            consumer_group=cfg.kafka.compute_group,
            checkpoint_location=cfg.checkpoint_location,
            trigger_interval_seconds=cfg.trigger_interval_seconds,
            query_name=cfg.query_name,
        )
        self._config = cfg
        self._etl = etl or CreditRiskETL()
        self._analytics = analytics or CreditRiskAnalytics()
        self._serving = serving_store or RedisAnalyticsStore(cfg.redis)

    def build_input_stream(self) -> DataFrame:
        raw_df = self.read_kafka_stream()
        parsed_df = self.parse_json_payload(raw_df, build_validated_event_schema())
        return parsed_df.select("parsed.*")

    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        started_monotonic = time.perf_counter()
        batch_key = f"compute-{batch_id}"

        batch_df.cache()
        try:
            received_count = batch_df.count()
            transformed_df, rejected_count = self._etl.transform(
                batch_df,
                revalidate=self._config.revalidate_inline,
            )
            processed_count = transformed_df.count()
            if processed_count == 0:
                return

            portfolio_df = self._persist_and_load_portfolio(transformed_df, batch_id)
            batch_credit = float(
                transformed_df.agg(F.coalesce(F.sum("AMT_CREDIT"), F.lit(0.0))).collect()[0][0]
            )
            duration_ms = round((time.perf_counter() - started_monotonic) * 1000, 2)
            refreshed_at = datetime.now(timezone.utc).isoformat()

            pipeline_status = {
                "batch_id": batch_key,
                "source_topic": self._config.kafka.validated_topic,
                "record_count_received": received_count,
                "record_count_processed": processed_count,
                "record_count_rejected": rejected_count,
                "processing_duration_ms": duration_ms,
                "status": "completed",
                "last_refresh": refreshed_at,
            }
            trend_point = {
                "batch_id": batch_key,
                "timestamp": refreshed_at,
                "batch_applications": processed_count,
                "batch_requested_amount": round(batch_credit, 2),
                "total_applications": portfolio_df.count(),
                "processing_duration_ms": duration_ms,
            }

            history = self._serving.get_pipeline_history()
            history.append(trend_point)
            snapshot = self._analytics.compute(
                portfolio_df,
                pipeline_status=pipeline_status,
                trends=history,
            )
            self._serving.publish_analytics(snapshot=snapshot, trend_point=trend_point)

            logger.info(
                "Compute batch_id=%s received=%s processed=%s rejected=%s duration_ms=%s",
                batch_key,
                received_count,
                processed_count,
                rejected_count,
                duration_ms,
            )
        finally:
            batch_df.unpersist()

    def _persist_and_load_portfolio(self, transformed_df: DataFrame, batch_id: int) -> DataFrame:
        state_dir = Path(self._config.state_store_location)
        batch_dir = state_dir / f"batch_{batch_id}"
        batch_dir.parent.mkdir(parents=True, exist_ok=True)
        transformed_df.write.mode("overwrite").parquet(str(batch_dir))
        return self._spark.read.parquet(str(state_dir / "batch_*")).dropDuplicates(["application_id"])
