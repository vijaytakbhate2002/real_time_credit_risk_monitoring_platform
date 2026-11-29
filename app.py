from __future__ import annotations

import argparse
import logging
import threading

import uvicorn

from src.api import create_api
from src.config import PipelineConfig
from src.db_store import PostgresStore
from src.kafka_client import ApplicationEventProducer
from src.pipeline import CreditFlowPipeline
from src.serving import RedisAnalyticsStore
from src.validation import RequestValidator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)

pipeline_config = PipelineConfig.from_env()
app = create_api(
    config=pipeline_config,
    producer=ApplicationEventProducer(pipeline_config.kafka),
    validator=RequestValidator(),
    postgres_store=PostgresStore(pipeline_config.postgres),
    redis_store=RedisAnalyticsStore(pipeline_config.redis),
)


def run_api(host: str = "0.0.0.0", port: int = 8000) -> None:
    uvicorn.run(app, host=host, port=port)


def run_pipeline(config: PipelineConfig | None = None) -> None:
    CreditFlowPipeline(config=config or pipeline_config).run()


def run_all(host: str = "0.0.0.0", port: int = 8000) -> None:
    api_thread = threading.Thread(target=run_api, kwargs={"host": host, "port": port}, daemon=True)
    api_thread.start()
    run_pipeline(pipeline_config)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="CreditFlow execution entrypoint")
    parser.add_argument(
        "--mode",
        choices=["pipeline", "api", "all"],
        default="pipeline",
        help="Component to run",
    )
    parser.add_argument("--host", default="0.0.0.0", help="API bind host")
    parser.add_argument("--port", default=8000, type=int, help="API bind port")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    if args.mode == "api":
        run_api(host=args.host, port=args.port)
    elif args.mode == "all":
        run_all(host=args.host, port=args.port)
    else:
        run_pipeline(pipeline_config)
