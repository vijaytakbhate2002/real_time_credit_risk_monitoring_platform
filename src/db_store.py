from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterator

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.base_stream import BaseKafkaStream
from src.config import DataStoreStreamConfig, PostgresConfig
from src.schema import ALL_FEATURE_COLUMNS, build_validated_event_schema

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BatchManifest:
    """Accounting record for one processed micro-batch."""

    batch_id: str
    source_topic: str
    record_count_received: int
    record_count_processed: int
    record_count_rejected: int
    processing_started_at: datetime
    processing_completed_at: datetime
    status: str
    output_location: str


class PostgresStore:
    """Repository for persisting validated events and batch manifests in PostgreSQL."""

    _CREATE_APPLICATIONS_SQL = """
    CREATE TABLE IF NOT EXISTS validated_applications (
        application_id TEXT PRIMARY KEY,
        event_timestamp TIMESTAMPTZ,
        validated_at TIMESTAMPTZ,
        batch_id TEXT NOT NULL,
        amt_credit DOUBLE PRECISION,
        amt_annuity DOUBLE PRECISION,
        amt_income_total DOUBLE PRECISION,
        name_contract_type TEXT,
        name_income_type TEXT,
        occupation_type TEXT,
        debt_to_income DOUBLE PRECISION,
        total_dpd_social_circle DOUBLE PRECISION,
        total_bureau_enquiries DOUBLE PRECISION,
        payload_json JSONB NOT NULL,
        ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """

    _CREATE_MANIFESTS_SQL = """
    CREATE TABLE IF NOT EXISTS batch_manifests (
        batch_id TEXT PRIMARY KEY,
        source_topic TEXT NOT NULL,
        record_count_received INTEGER NOT NULL,
        record_count_processed INTEGER NOT NULL,
        record_count_rejected INTEGER NOT NULL,
        processing_started_at TIMESTAMPTZ NOT NULL,
        processing_completed_at TIMESTAMPTZ NOT NULL,
        status TEXT NOT NULL,
        output_location TEXT NOT NULL
    );
    """

    _UPSERT_APPLICATION_SQL = """
    INSERT INTO validated_applications (
        application_id,
        event_timestamp,
        validated_at,
        batch_id,
        amt_credit,
        amt_annuity,
        amt_income_total,
        name_contract_type,
        name_income_type,
        occupation_type,
        debt_to_income,
        total_dpd_social_circle,
        total_bureau_enquiries,
        payload_json
    ) VALUES %s
    ON CONFLICT (application_id) DO UPDATE SET
        event_timestamp = EXCLUDED.event_timestamp,
        validated_at = EXCLUDED.validated_at,
        batch_id = EXCLUDED.batch_id,
        amt_credit = EXCLUDED.amt_credit,
        amt_annuity = EXCLUDED.amt_annuity,
        amt_income_total = EXCLUDED.amt_income_total,
        name_contract_type = EXCLUDED.name_contract_type,
        name_income_type = EXCLUDED.name_income_type,
        occupation_type = EXCLUDED.occupation_type,
        debt_to_income = EXCLUDED.debt_to_income,
        total_dpd_social_circle = EXCLUDED.total_dpd_social_circle,
        total_bureau_enquiries = EXCLUDED.total_bureau_enquiries,
        payload_json = EXCLUDED.payload_json,
        ingested_at = NOW();
    """

    _UPSERT_MANIFEST_SQL = """
    INSERT INTO batch_manifests (
        batch_id,
        source_topic,
        record_count_received,
        record_count_processed,
        record_count_rejected,
        processing_started_at,
        processing_completed_at,
        status,
        output_location
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (batch_id) DO UPDATE SET
        record_count_received = EXCLUDED.record_count_received,
        record_count_processed = EXCLUDED.record_count_processed,
        record_count_rejected = EXCLUDED.record_count_rejected,
        processing_started_at = EXCLUDED.processing_started_at,
        processing_completed_at = EXCLUDED.processing_completed_at,
        status = EXCLUDED.status,
        output_location = EXCLUDED.output_location;
    """

    def __init__(self, config: PostgresConfig | None = None) -> None:
        self._config = config or PostgresConfig.from_env()
        self._schema_ready = False

    @contextmanager
    def _connection(self) -> Iterator[Any]:
        import psycopg2

        conn = psycopg2.connect(self._config.dsn)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def ensure_schema(self) -> None:
        if self._schema_ready:
            return
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(self._CREATE_APPLICATIONS_SQL)
                cur.execute(self._CREATE_MANIFESTS_SQL)
        self._schema_ready = True

    def save_batch(self, records: list[dict[str, Any]], manifest: BatchManifest) -> None:
        self.ensure_schema()
        from psycopg2.extras import execute_values

        rows = [self._to_db_tuple(rec, manifest.batch_id) for rec in records]
        with self._connection() as conn:
            with conn.cursor() as cur:
                if rows:
                    execute_values(cur, self._UPSERT_APPLICATION_SQL, rows)
                cur.execute(
                    self._UPSERT_MANIFEST_SQL,
                    (
                        manifest.batch_id,
                        manifest.source_topic,
                        manifest.record_count_received,
                        manifest.record_count_processed,
                        manifest.record_count_rejected,
                        manifest.processing_started_at,
                        manifest.processing_completed_at,
                        manifest.status,
                        manifest.output_location,
                    ),
                )

    def get_latest_manifest(self) -> dict[str, Any] | None:
        self.ensure_schema()
        query = """
        SELECT batch_id, source_topic, record_count_received, record_count_processed,
               record_count_rejected, processing_started_at, processing_completed_at,
               status, output_location
        FROM batch_manifests
        ORDER BY processing_completed_at DESC
        LIMIT 1;
        """
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query)
                row = cur.fetchone()
                if row is None:
                    return None
                columns = [desc[0] for desc in cur.description]
                return dict(zip(columns, row))

    def get_total_applications(self) -> int:
        self.ensure_schema()
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM validated_applications;")
                row = cur.fetchone()
                return int(row[0]) if row else 0

    def health_check(self) -> bool:
        try:
            with self._connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1;")
            return True
        except Exception:
            return False

    @staticmethod
    def _to_db_tuple(record: dict[str, Any], batch_id: str) -> tuple[Any, ...]:
        features = {col: record.get(col) for col in ALL_FEATURE_COLUMNS}
        return (
            record["application_id"],
            record.get("event_timestamp"),
            record.get("validated_at"),
            batch_id,
            record.get("AMT_CREDIT"),
            record.get("AMT_ANNUITY"),
            record.get("AMT_INCOME_TOTAL"),
            record.get("NAME_CONTRACT_TYPE"),
            record.get("NAME_INCOME_TYPE"),
            record.get("OCCUPATION_TYPE"),
            record.get("DEBT_TO_INCOME"),
            record.get("TOTAL_DPD_SOCIAL_CIRCLE"),
            record.get("TOTAL_BUREAU_ENQUIRIES"),
            json.dumps(features),
        )


class DataStoreStream(BaseKafkaStream):
    """Consumes validated events from Kafka and persists them to PostgreSQL."""

    def __init__(
        self,
        spark: SparkSession,
        config: DataStoreStreamConfig | None = None,
        store: PostgresStore | None = None,
    ) -> None:
        cfg = config or DataStoreStreamConfig.from_env()
        super().__init__(
            spark=spark,
            kafka_config=cfg.kafka,
            source_topic=cfg.kafka.validated_topic,
            consumer_group=cfg.kafka.storage_group,
            checkpoint_location=cfg.checkpoint_location,
            trigger_interval_seconds=cfg.trigger_interval_seconds,
            query_name=cfg.query_name,
        )
        self._config = cfg
        self._store = store or PostgresStore(cfg.postgres)

    def build_input_stream(self) -> DataFrame:
        raw_df = self.read_kafka_stream()
        parsed_df = self.parse_json_payload(raw_df, build_validated_event_schema())
        return parsed_df.select("parsed.*")

    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        started_at = datetime.now(timezone.utc)
        batch_key = f"storage-{batch_id}"

        batch_df.cache()
        try:
            received_count = batch_df.count()
            dedup_df = batch_df.dropDuplicates(["application_id"])
            records = [row.asDict(recursive=True) for row in dedup_df.collect()]
            processed_count = len(records)
            rejected_count = max(received_count - processed_count, 0)

            manifest = BatchManifest(
                batch_id=batch_key,
                source_topic=self._config.kafka.validated_topic,
                record_count_received=received_count,
                record_count_processed=processed_count,
                record_count_rejected=rejected_count,
                processing_started_at=started_at,
                processing_completed_at=datetime.now(timezone.utc),
                status="completed",
                output_location=f"{self._config.postgres.jdbc_url}/validated_applications",
            )
            self._store.save_batch(records=records, manifest=manifest)

            logger.info(
                "DataStore batch_id=%s received=%s stored=%s deduplicated=%s",
                batch_key,
                received_count,
                processed_count,
                rejected_count,
            )
        except Exception:
            failed_manifest = BatchManifest(
                batch_id=batch_key,
                source_topic=self._config.kafka.validated_topic,
                record_count_received=0,
                record_count_processed=0,
                record_count_rejected=0,
                processing_started_at=started_at,
                processing_completed_at=datetime.now(timezone.utc),
                status="failed",
                output_location=f"{self._config.postgres.jdbc_url}/validated_applications",
            )
            try:
                self._store.save_batch(records=[], manifest=failed_manifest)
            except Exception:
                logger.exception("Failed to write failed batch manifest for %s", batch_key)
            raise
        finally:
            batch_df.unpersist()
