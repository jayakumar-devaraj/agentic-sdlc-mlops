"""Entrypoint: python -m agentic_mlops.main"""

from __future__ import annotations

import logging
import os

import mlflow

from agentic_mlops import consumer


def main() -> None:
    logging.basicConfig(level=logging.INFO)

    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI")
    if tracking_uri:
        mlflow.set_tracking_uri(tracking_uri)

    db_path = os.environ.get("DUCKDB_PATH", "/data/telemetry.duckdb")
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "")
    if not bootstrap_servers:
        raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS must be set to run the consumer")

    consumer.run(db_path, bootstrap_servers)


if __name__ == "__main__":
    main()
