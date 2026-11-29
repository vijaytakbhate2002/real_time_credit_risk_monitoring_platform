from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from src.config import KafkaConfig

logger = logging.getLogger(__name__)


class ApplicationEventProducer:
    """Thread-safe lazy Kafka producer for incoming application events."""

    def __init__(self, config: KafkaConfig | None = None) -> None:
        self._config = config or KafkaConfig.from_env()
        self._producer: Any = None

    @property
    def topic(self) -> str:
        return self._config.raw_topic

    def _get_producer(self) -> Any:
        if self._producer is None:
            from kafka import KafkaProducer

            self._producer = KafkaProducer(
                bootstrap_servers=self._config.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks=self._config.producer_acks,
                retries=self._config.producer_retries,
            )
        return self._producer

    def publish(self, application_id: str, input_features: dict[str, Any]) -> dict[str, Any]:
        message = {
            "application_id": application_id,
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
            "input_features": input_features,
        }
        producer = self._get_producer()
        future = producer.send(
            topic=self._config.raw_topic,
            key=application_id,
            value=message,
        )
        future.get(timeout=10)
        logger.info("Published event application_id=%s topic=%s", application_id, self._config.raw_topic)
        return message

    def close(self) -> None:
        if self._producer is not None:
            self._producer.flush()
            self._producer.close()
            self._producer = None
