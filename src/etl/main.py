"""Entry point for the Flink-Kafka-Delta ETL pipeline."""

from __future__ import annotations

import argparse
import logging
import sys

import structlog

from etl.config import load_config
from etl.flink_pipeline import build_pipeline, create_flink_env

logger = structlog.get_logger(__name__)


def configure_logging(level: str) -> None:
    """Configure structlog for the application."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.dev.ConsoleRenderer()
            if level == "DEBUG"
            else structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level.upper(), logging.INFO)
        ),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Flink-Kafka-Delta ETL Ingestion Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default=None,
        help="Path to YAML config file (default: config/settings.yaml)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate configuration and exit without starting the pipeline",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Main entry point for the ETL pipeline."""
    args = parse_args(argv)

    config = load_config(args.config)
    configure_logging(config.logging.level)

    logger.info(
        "pipeline_starting",
        kafka_topic=config.kafka.topic,
        delta_path=config.delta.table_path,
        parallelism=config.flink.parallelism,
    )

    if args.dry_run:
        logger.info("dry_run_complete", config=str(config))
        print("Configuration is valid. Dry run complete.")
        return

    env = create_flink_env(config)
    build_pipeline(env, config)

    logger.info("executing_flink_job")
    try:
        env.execute("flink-kafka-delta-etl")
    except Exception:
        logger.exception("pipeline_failed")
        sys.exit(1)


if __name__ == "__main__":
    main()
