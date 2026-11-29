from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from src.config import PipelineConfig
from src.db_store import PostgresStore
from src.kafka_client import ApplicationEventProducer
from src.serving import RedisAnalyticsStore
from src.validation import RequestValidator

logger = logging.getLogger(__name__)


class ApplicationEventRequest(BaseModel):
    application_id: str
    input_features: dict[str, Any]


def create_api(
    config: PipelineConfig | None = None,
    producer: ApplicationEventProducer | None = None,
    validator: RequestValidator | None = None,
    postgres_store: PostgresStore | None = None,
    redis_store: RedisAnalyticsStore | None = None,
) -> FastAPI:
    cfg = config or PipelineConfig.from_env()
    event_producer = producer or ApplicationEventProducer(cfg.kafka)
    request_validator = validator or RequestValidator()
    pg_store = postgres_store or PostgresStore(cfg.postgres)
    serving_store = redis_store or RedisAnalyticsStore(cfg.redis)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        event_producer.close()

    api = FastAPI(title="CreditFlow API", lifespan=lifespan)

    @api.get("/health")
    def health_check() -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "CreditFlow API",
            "postgres": pg_store.health_check(),
            "redis": serving_store.health_check(),
        }

    @api.post("/application-event", status_code=201)
    def application_event(request: ApplicationEventRequest) -> dict[str, str]:
        result = request_validator.validate(request.input_features)
        if not result.is_valid:
            logger.warning(
                "Validation failed for %s | errors=%s",
                request.application_id,
                result.errors,
            )
            raise HTTPException(status_code=400, detail={"errors": result.errors})

        event_producer.publish(request.application_id, result.data)
        return {
            "status": "published",
            "application_id": request.application_id,
            "topic": event_producer.topic,
        }

    @api.post("/validate")
    def validate_only(request: ApplicationEventRequest) -> dict[str, str]:
        result = request_validator.validate(request.input_features)
        if not result.is_valid:
            raise HTTPException(status_code=400, detail={"errors": result.errors})
        return {"status": "valid", "application_id": request.application_id}

    @api.get("/analytics/latest")
    def latest_analytics() -> dict[str, Any]:
        snapshot = serving_store.get_latest_analytics()
        if snapshot is None:
            raise HTTPException(status_code=404, detail="No analytics snapshot available yet")
        return snapshot

    @api.get("/pipeline/status")
    def pipeline_status() -> dict[str, Any]:
        latest_manifest = pg_store.get_latest_manifest()
        snapshot = serving_store.get_latest_analytics()
        return {
            "storage_manifest": latest_manifest,
            "compute_status": snapshot.get("pipeline_status") if snapshot else None,
        }

    return api
