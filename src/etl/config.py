"""Configuration management for the ETL pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml


@dataclass(frozen=True)
class KafkaConfig:
    """Kafka consumer configuration."""

    bootstrap_servers: str = "localhost:9092"
    topic: str = "etl-ingest-events"
    group_id: str = "flink-etl-consumer-group"
    auto_offset_reset: str = "earliest"


@dataclass(frozen=True)
class FlinkConfig:
    """Apache Flink runtime configuration."""

    parallelism: int = 1
    checkpoint_interval_ms: int = 60000
    checkpoint_dir: str = "file:///tmp/flink-checkpoints"
    restart_strategy: str = "fixed-delay"
    restart_attempts: int = 3
    restart_delay_ms: int = 10000


@dataclass(frozen=True)
class DeltaConfig:
    """Delta Lake storage configuration."""

    table_path: str = "./delta_output/events"
    partition_columns: list[str] = field(default_factory=lambda: ["event_date"])
    write_mode: str = "append"
    batch_size: int = 1000
    optimize_interval_seconds: int = 3600


@dataclass(frozen=True)
class LoggingConfig:
    """Logging configuration."""

    level: str = "INFO"
    format: str = "json"


@dataclass(frozen=True)
class PipelineConfig:
    """Top-level pipeline configuration."""

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    flink: FlinkConfig = field(default_factory=FlinkConfig)
    delta: DeltaConfig = field(default_factory=DeltaConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)


def _apply_env_overrides(data: dict) -> dict:  # type: ignore[type-arg]
    """Apply environment variable overrides with ETL_ prefix."""
    env_map = {
        "ETL_KAFKA_BOOTSTRAP_SERVERS": ("kafka", "bootstrap_servers"),
        "ETL_KAFKA_TOPIC": ("kafka", "topic"),
        "ETL_KAFKA_GROUP_ID": ("kafka", "group_id"),
        "ETL_KAFKA_AUTO_OFFSET_RESET": ("kafka", "auto_offset_reset"),
        "ETL_FLINK_PARALLELISM": ("flink", "parallelism"),
        "ETL_FLINK_CHECKPOINT_INTERVAL_MS": ("flink", "checkpoint_interval_ms"),
        "ETL_FLINK_CHECKPOINT_DIR": ("flink", "checkpoint_dir"),
        "ETL_DELTA_TABLE_PATH": ("delta", "table_path"),
        "ETL_DELTA_WRITE_MODE": ("delta", "write_mode"),
        "ETL_DELTA_BATCH_SIZE": ("delta", "batch_size"),
        "ETL_LOG_LEVEL": ("logging", "level"),
    }

    for env_var, (section, key) in env_map.items():
        value = os.environ.get(env_var)
        if value is not None:
            if section not in data:
                data[section] = {}
            original = data[section].get(key)
            if isinstance(original, int):
                data[section][key] = int(value)
            else:
                data[section][key] = value

    return data


def load_config(config_path: str | None = None) -> PipelineConfig:
    """Load pipeline configuration from YAML file with environment overrides.

    Args:
        config_path: Path to YAML config file. Defaults to config/settings.yaml.

    Returns:
        Fully resolved PipelineConfig instance.
    """
    if config_path is None:
        config_path = os.environ.get(
            "ETL_CONFIG_PATH",
            str(Path(__file__).parent.parent.parent / "config" / "settings.yaml"),
        )

    data: dict = {}  # type: ignore[type-arg]
    config_file = Path(config_path)
    if config_file.exists():
        with open(config_file) as f:
            data = yaml.safe_load(f) or {}

    data = _apply_env_overrides(data)

    kafka_data = data.get("kafka", {})
    flink_data = data.get("flink", {})
    delta_data = data.get("delta", {})
    logging_data = data.get("logging", {})

    return PipelineConfig(
        kafka=KafkaConfig(**kafka_data),
        flink=FlinkConfig(**flink_data),
        delta=DeltaConfig(**delta_data),
        logging=LoggingConfig(**logging_data),
    )
