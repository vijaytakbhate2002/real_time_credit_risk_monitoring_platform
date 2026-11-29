from __future__ import annotations

import importlib.util
import json
import os
import shutil
import socket
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from fastapi import HTTPException

import app as app_entrypoint
from src.api import ApplicationEventRequest, create_api
from src.config import KafkaConfig, PipelineConfig, PostgresConfig, RedisConfig
from src.db_store import BatchManifest, PostgresStore
from src.pipeline import CreditFlowPipeline
from src.schema import (
    ALL_FEATURE_COLUMNS,
    CreditSchema,
    build_event_envelope_schema,
    build_spark_schema,
    build_validated_event_schema,
)
from src.serving import RedisAnalyticsStore
from src.validation import RequestValidator


def sample_valid_features() -> dict:
    return {
        "AMT_CREDIT": 406597.5,
        "AMT_ANNUITY": 24700.5,
        "AMT_GOODS_PRICE": 351000.0,
        "AMT_INCOME_TOTAL": 202500.0,
        "OBS_30_CNT_SOCIAL_CIRCLE": 2.0,
        "DEF_30_CNT_SOCIAL_CIRCLE": 2.0,
        "OBS_60_CNT_SOCIAL_CIRCLE": 2.0,
        "DEF_60_CNT_SOCIAL_CIRCLE": 2.0,
        "AMT_REQ_CREDIT_BUREAU_HOUR": 0.0,
        "AMT_REQ_CREDIT_BUREAU_DAY": 0.0,
        "AMT_REQ_CREDIT_BUREAU_WEEK": 0.0,
        "AMT_REQ_CREDIT_BUREAU_MON": 0.0,
        "AMT_REQ_CREDIT_BUREAU_QRT": 0.0,
        "AMT_REQ_CREDIT_BUREAU_YEAR": 1.0,
        "EXT_SOURCE_1": 0.083,
        "EXT_SOURCE_2": 0.2629,
        "EXT_SOURCE_3": 0.1394,
        "DAYS_BIRTH": -9461,
        "DAYS_EMPLOYED": -637,
        "DAYS_REGISTRATION": -3648.0,
        "DAYS_ID_PUBLISH": -2120,
        "DAYS_LAST_PHONE_CHANGE": -1134.0,
        "NAME_CONTRACT_TYPE": "Cash loans",
        "CODE_GENDER": "M",
        "FLAG_OWN_CAR": "N",
        "FLAG_OWN_REALTY": "Y",
        "CNT_CHILDREN": 0,
        "CNT_FAM_MEMBERS": 1.0,
        "NAME_INCOME_TYPE": "Working",
        "NAME_EDUCATION_TYPE": "Secondary / secondary special",
        "NAME_FAMILY_STATUS": "Single / not married",
        "NAME_HOUSING_TYPE": "House / apartment",
        "OCCUPATION_TYPE": "Laborers",
        "ORGANIZATION_TYPE": "Business Entity Type 3",
        "REGION_RATING_CLIENT": 2,
        "REGION_RATING_CLIENT_W_CITY": 2,
        "DEBT_TO_INCOME": 2.0079,
        "ANNUITY_TO_INCOME": 0.122,
        "LOAN_TO_VALUE": 1.1584,
        "AGE_YEARS": 25.9,
        "YEARS_EMPLOYED": 1.7,
        "TOTAL_DPD_SOCIAL_CIRCLE": 4.0,
        "TOTAL_BUREAU_ENQUIRIES": 1.0,
    }


def _port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


def _route_endpoint(api_app, path: str):
    for route in api_app.routes:
        if getattr(route, "path", None) == path:
            return route.endpoint
    raise AssertionError(f"Route not found: {path}")


class TestConfigAndSchemas(unittest.TestCase):
    def test_kafka_topics_match_project_spec(self) -> None:
        cfg = KafkaConfig()
        self.assertEqual(cfg.raw_topic, "application-event-risk-monitoring")
        self.assertEqual(cfg.validated_topic, "validated-event")
        self.assertFalse(hasattr(cfg, "dead_letter_topic"))

    def test_pipeline_config_from_env(self) -> None:
        with patch.dict(
            os.environ,
            {
                "KAFKA_BOOTSTRAP_SERVERS": "kafka:29092",
                "KAFKA_VALIDATED_TOPIC": "validated-event",
                "POSTGRES_HOST": "postgres",
                "REDIS_HOST": "redis",
            },
        ):
            cfg = PipelineConfig.from_env()
            self.assertEqual(cfg.kafka.bootstrap_servers, "kafka:29092")
            self.assertEqual(cfg.postgres.host, "postgres")
            self.assertEqual(cfg.redis.host, "redis")

    def test_schema_builders(self) -> None:
        schema = CreditSchema()
        self.assertEqual(len(schema.feature_columns), len(ALL_FEATURE_COLUMNS))
        envelope = build_event_envelope_schema()
        self.assertEqual(
            [f.name for f in envelope.fields],
            ["application_id", "event_timestamp", "input_features"],
        )
        flat = build_spark_schema()
        self.assertEqual(len(flat.fields), 1 + len(ALL_FEATURE_COLUMNS))
        validated = build_validated_event_schema()
        self.assertEqual(len(validated.fields), 3 + len(ALL_FEATURE_COLUMNS))


class TestRequestValidatorAndAPI(unittest.TestCase):
    def setUp(self) -> None:
        self.validator = RequestValidator()
        self.mock_producer = MagicMock()
        self.mock_producer.topic = "application-event-risk-monitoring"
        self.mock_pg = MagicMock()
        self.mock_pg.health_check.return_value = True
        self.mock_pg.get_latest_manifest.return_value = {"batch_id": "storage-1", "status": "completed"}
        self.mock_redis = MagicMock()
        self.mock_redis.health_check.return_value = True
        self.mock_redis.get_latest_analytics.return_value = {
            "overview": {"total_applications": 10},
            "pipeline_status": {"batch_id": "compute-1"},
        }
        self.api = create_api(
            producer=self.mock_producer,
            validator=self.validator,
            postgres_store=self.mock_pg,
            redis_store=self.mock_redis,
        )

    def test_request_validator_defaults_and_coercion(self) -> None:
        payload = sample_valid_features()
        payload["DEF_30_CNT_SOCIAL_CIRCLE"] = None
        payload["CNT_CHILDREN"] = "2"
        result = self.validator.validate(payload)
        self.assertTrue(result.is_valid)
        self.assertEqual(result.data["DEF_30_CNT_SOCIAL_CIRCLE"], 0.0)
        self.assertEqual(result.data["CNT_CHILDREN"], 2)

    def test_request_validator_rejects_invalid_enum_and_bounds(self) -> None:
        payload = sample_valid_features()
        payload["NAME_CONTRACT_TYPE"] = "Invalid loan"
        payload["AGE_YEARS"] = 12.0
        result = self.validator.validate(payload)
        self.assertFalse(result.is_valid)
        self.assertEqual(len(result.errors), 2)

    def test_valid_application_event_publishes_to_kafka(self) -> None:
        endpoint = _route_endpoint(self.api, "/application-event")
        body = endpoint(
            ApplicationEventRequest(
                application_id="APP-100002",
                input_features=sample_valid_features(),
            )
        )
        self.assertEqual(body["status"], "published")
        self.assertEqual(body["topic"], "application-event-risk-monitoring")
        self.mock_producer.publish.assert_called_once()

    def test_validate_endpoint_does_not_publish(self) -> None:
        endpoint = _route_endpoint(self.api, "/validate")
        body = endpoint(
            ApplicationEventRequest(
                application_id="APP-100002",
                input_features=sample_valid_features(),
            )
        )
        self.assertEqual(body["status"], "valid")
        self.mock_producer.publish.assert_not_called()

    def test_invalid_application_event_raises_400(self) -> None:
        endpoint = _route_endpoint(self.api, "/application-event")
        bad = sample_valid_features()
        bad["AMT_CREDIT"] = -50.0
        with self.assertRaises(HTTPException) as ctx:
            endpoint(ApplicationEventRequest(application_id="APP-BAD", input_features=bad))
        self.assertEqual(ctx.exception.status_code, 400)
        self.mock_producer.publish.assert_not_called()

    def test_health_and_analytics_endpoints(self) -> None:
        health = _route_endpoint(self.api, "/health")()
        self.assertTrue(health["postgres"])
        self.assertTrue(health["redis"])

        analytics = _route_endpoint(self.api, "/analytics/latest")()
        self.assertEqual(analytics["overview"]["total_applications"], 10)

        status = _route_endpoint(self.api, "/pipeline/status")()
        self.assertEqual(status["storage_manifest"]["batch_id"], "storage-1")


class TestSimulatorAndPipelineWiring(unittest.TestCase):
    def test_app_entrypoint_exports(self) -> None:
        self.assertIsNotNone(app_entrypoint.app)
        self.assertTrue(callable(app_entrypoint.run_pipeline))
        self.assertTrue(callable(app_entrypoint.run_api))
        self.assertTrue(callable(app_entrypoint.run_all))

    @unittest.skipUnless(importlib.util.find_spec("requests"), "requests package required")
    def test_simulator_loads_and_posts(self) -> None:
        from source.simulator import Simulator

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "sim.csv"
            payload_json = json.dumps(sample_valid_features()).replace('"', '""')
            csv_path.write_text(
                f'application_id,input_json\n"APP-1","{payload_json}"\n',
                encoding="utf-8",
            )
            sim = Simulator(csv_path=csv_path, delay=0.0, limit=1)
            mock_resp = MagicMock(status_code=201)
            with patch("source.simulator.requests.post", return_value=mock_resp) as mock_post:
                sim.run()
                mock_post.assert_called_once()

    def test_postgres_tuple_serialization(self) -> None:
        record = {"application_id": "APP-100002", **sample_valid_features()}
        row = PostgresStore._to_db_tuple(record, batch_id="storage-0")
        self.assertEqual(row[0], "APP-100002")
        self.assertEqual(row[3], "storage-0")
        self.assertIn("AMT_CREDIT", row[-1])

    def test_redis_key_naming(self) -> None:
        store = RedisAnalyticsStore()
        self.assertEqual(store.latest_key, "creditflow:analytics:latest")
        self.assertEqual(store.history_key, "creditflow:pipeline:history")

    @patch("src.pipeline.ComputeStream")
    @patch("src.pipeline.DataStoreStream")
    @patch("src.pipeline.ValidationStream")
    @patch("src.pipeline.time.sleep")
    def test_pipeline_startup_sequence(
        self,
        mock_sleep,
        mock_validation_cls,
        mock_store_cls,
        mock_compute_cls,
    ) -> None:
        order: list[str] = []
        for name, cls in [
            ("validation", mock_validation_cls),
            ("data_store", mock_store_cls),
            ("compute", mock_compute_cls),
        ]:
            instance = MagicMock()
            instance.query_name = name
            instance.start.side_effect = lambda n=name: order.append(n)
            cls.return_value = instance

        mock_pg = MagicMock()
        mock_spark = MagicMock()
        cfg = PipelineConfig(warmup_seconds=2)

        pipeline = CreditFlowPipeline(
            config=cfg,
            spark=mock_spark,
            postgres_store=mock_pg,
            redis_store=MagicMock(),
        )
        pipeline.start()

        mock_pg.ensure_schema.assert_called_once()
        mock_sleep.assert_called_once_with(2)
        self.assertEqual(order, ["validation", "data_store", "compute"])


@unittest.skipUnless(
    _port_open(os.getenv("POSTGRES_HOST", "localhost"), int(os.getenv("POSTGRES_PORT", "5432"))),
    "PostgreSQL service not reachable",
)
class TestPostgresIntegration(unittest.TestCase):
    def test_save_batch_idempotent_upsert(self) -> None:
        from datetime import datetime, timezone

        store = PostgresStore(PostgresConfig.from_env())
        store.ensure_schema()
        now = datetime.now(timezone.utc)
        rec = {
            "application_id": "APP-CI-1",
            "event_timestamp": now.isoformat(),
            "validated_at": now.isoformat(),
            **sample_valid_features(),
        }
        manifest = BatchManifest(
            batch_id="storage-ci-1",
            source_topic="validated-event",
            record_count_received=1,
            record_count_processed=1,
            record_count_rejected=0,
            processing_started_at=now,
            processing_completed_at=now,
            status="completed",
            output_location="jdbc:postgresql://localhost:5432/creditflow/validated_applications",
        )
        store.save_batch([rec], manifest)
        store.save_batch([rec], manifest)
        self.assertTrue(store.health_check())
        self.assertGreaterEqual(store.get_total_applications(), 1)
        latest = store.get_latest_manifest()
        self.assertIsNotNone(latest)
        self.assertEqual(latest["status"], "completed")


@unittest.skipUnless(
    _port_open(os.getenv("REDIS_HOST", "localhost"), int(os.getenv("REDIS_PORT", "6379"))),
    "Redis service not reachable",
)
class TestRedisIntegration(unittest.TestCase):
    def test_publish_and_read_analytics(self) -> None:
        store = RedisAnalyticsStore(RedisConfig.from_env())
        self.assertTrue(store.health_check())
        snapshot = {"overview": {"total_applications": 3}, "pipeline_status": {"batch_id": "compute-ci"}}
        trend = {"batch_id": "compute-ci", "total_applications": 3}
        store.publish_analytics(snapshot=snapshot, trend_point=trend)
        loaded = store.get_latest_analytics()
        self.assertIsNotNone(loaded)
        self.assertEqual(loaded["overview"]["total_applications"], 3)
        history = store.get_pipeline_history(limit=5)
        self.assertGreaterEqual(len(history), 1)


@unittest.skipUnless(shutil.which("java"), "Java runtime required for local PySpark execution")
class TestPySparkBatchAndAnalytics(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from src.compute import CreditRiskAnalytics, CreditRiskETL
        from src.config import SparkConfig
        from src.pipeline import SparkSessionFactory
        from src.validation import validate_batch

        cls.spark = SparkSessionFactory.build(SparkConfig(kafka_package=""))
        cls.etl = CreditRiskETL()
        cls.analytics = CreditRiskAnalytics()
        cls.validate_batch = staticmethod(validate_batch)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_validate_etl_and_analytics(self) -> None:
        valid_row = {"application_id": "APP-1", **sample_valid_features()}
        invalid_row = {"application_id": "APP-2", **sample_valid_features(), "AMT_CREDIT": -10.0}
        df = self.spark.createDataFrame([valid_row, invalid_row], schema=build_spark_schema())

        valid_df, invalid_df = self.validate_batch(df)
        self.assertEqual(valid_df.count(), 1)
        self.assertEqual(invalid_df.count(), 1)

        enriched_df, rejected = self.etl.transform(valid_df, revalidate=True)
        self.assertEqual(rejected, 0)
        self.assertIn("rule_segment", enriched_df.columns)
        snapshot = self.analytics.compute(
            enriched_df,
            pipeline_status={"batch_id": "compute-0", "last_refresh": "2026-11-29T00:00:00Z"},
            trends=[{"batch_id": "compute-0", "total_applications": 1}],
        )
        self.assertEqual(snapshot["overview"]["total_applications"], 1)
        self.assertEqual(len(snapshot["product_analysis"]["by_contract_type"]), 1)
        self.assertGreaterEqual(len(snapshot["customer_segmentation"]["income_bands"]), 1)
        self.assertGreaterEqual(len(snapshot["portfolio_analytics"]["segment_summary"]), 1)


if __name__ == "__main__":
    unittest.main()
