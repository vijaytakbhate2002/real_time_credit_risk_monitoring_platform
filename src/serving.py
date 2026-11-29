from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from src.config import RedisConfig

logger = logging.getLogger(__name__)


class RedisAnalyticsStore:
    """Publishes and retrieves precomputed credit risk analytics from Redis."""

    def __init__(self, config: RedisConfig | None = None) -> None:
        self._config = config or RedisConfig.from_env()
        self._client: Any = None

    @property
    def latest_key(self) -> str:
        return f"{self._config.key_prefix}:analytics:latest"

    @property
    def history_key(self) -> str:
        return f"{self._config.key_prefix}:pipeline:history"

    @property
    def health_key(self) -> str:
        return f"{self._config.key_prefix}:health"

    def _get_client(self) -> Any:
        if self._client is None:
            import redis

            self._client = redis.Redis(
                host=self._config.host,
                port=self._config.port,
                db=self._config.db,
                password=self._config.password,
                decode_responses=True,
            )
        return self._client

    def publish_analytics(
        self,
        snapshot: dict[str, Any],
        trend_point: dict[str, Any] | None = None,
    ) -> None:
        client = self._get_client()
        pipe = client.pipeline()
        pipe.set(
            self.latest_key,
            json.dumps(snapshot, default=str),
            ex=self._config.analytics_ttl_seconds,
        )
        if trend_point is not None:
            pipe.rpush(self.history_key, json.dumps(trend_point, default=str))
            pipe.ltrim(self.history_key, -self._config.history_limit, -1)
            pipe.expire(self.history_key, self._config.analytics_ttl_seconds)
        pipe.set(
            self.health_key,
            datetime.now(timezone.utc).isoformat(),
            ex=self._config.analytics_ttl_seconds,
        )
        pipe.execute()
        logger.info("Published analytics snapshot to Redis key=%s", self.latest_key)

    def get_latest_analytics(self) -> dict[str, Any] | None:
        raw = self._get_client().get(self.latest_key)
        if not raw:
            return None
        return json.loads(raw)

    def get_pipeline_history(self, limit: int = 50) -> list[dict[str, Any]]:
        items = self._get_client().lrange(self.history_key, -limit, -1)
        return [json.loads(item) for item in items]

    def health_check(self) -> bool:
        try:
            return bool(self._get_client().ping())
        except Exception:
            return False
