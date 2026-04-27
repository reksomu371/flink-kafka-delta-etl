"""Tests for configuration management."""

from __future__ import annotations

import os
from unittest import mock

import pytest

from etl.config import (
    DeltaConfig,
    FlinkConfig,
    KafkaConfig,
    LoggingConfig,
    PipelineConfig,
    load_config,
)


class TestKafkaConfig:
    def test_defaults(self) -> None:
        config = KafkaConfig()
        assert config.bootstrap_servers == "localhost:9092"
        assert config.topic == "etl-ingest-events"
        assert config.group_id == "flink-etl-consumer-group"
        assert config.auto_offset_reset == "earliest"

    def test_custom_values(self) -> None:
        config = KafkaConfig(
            bootstrap_servers="broker:9093",
            topic="my-topic",
            group_id="my-group",
            auto_offset_reset="latest",
        )
        assert config.bootstrap_servers == "broker:9093"
        assert config.topic == "my-topic"

    def test_immutable(self) -> None:
        config = KafkaConfig()
        with pytest.raises(AttributeError):
            config.topic = "new-topic"  # type: ignore[misc]


class TestFlinkConfig:
    def test_defaults(self) -> None:
        config = FlinkConfig()
        assert config.parallelism == 1
        assert config.checkpoint_interval_ms == 60000
        assert config.restart_attempts == 3

    def test_custom_parallelism(self) -> None:
        config = FlinkConfig(parallelism=4)
        assert config.parallelism == 4


class TestDeltaConfig:
    def test_defaults(self) -> None:
        config = DeltaConfig()
        assert config.table_path == "./delta_output/events"
        assert config.partition_columns == ["event_date"]
        assert config.write_mode == "append"
        assert config.batch_size == 1000

    def test_custom_partition_columns(self) -> None:
        config = DeltaConfig(partition_columns=["event_date", "source"])
        assert len(config.partition_columns) == 2


class TestLoggingConfig:
    def test_defaults(self) -> None:
        config = LoggingConfig()
        assert config.level == "INFO"
        assert config.format == "json"


class TestPipelineConfig:
    def test_defaults(self) -> None:
        config = PipelineConfig()
        assert isinstance(config.kafka, KafkaConfig)
        assert isinstance(config.flink, FlinkConfig)
        assert isinstance(config.delta, DeltaConfig)
        assert isinstance(config.logging, LoggingConfig)


class TestLoadConfig:
    def test_load_from_yaml(self, temp_config_file: str) -> None:
        config = load_config(temp_config_file)
        assert config.kafka.bootstrap_servers == "test-broker:9092"
        assert config.kafka.topic == "test-events"
        assert config.kafka.group_id == "test-consumer-group"
        assert config.kafka.auto_offset_reset == "latest"
        assert config.flink.parallelism == 2
        assert config.delta.table_path == "/tmp/test-delta"
        assert config.logging.level == "DEBUG"

    def test_load_nonexistent_file_uses_defaults(self) -> None:
        config = load_config("/nonexistent/path.yaml")
        assert config.kafka.bootstrap_servers == "localhost:9092"
        assert config.flink.parallelism == 1

    def test_env_override_kafka(self, temp_config_file: str) -> None:
        with mock.patch.dict(os.environ, {"ETL_KAFKA_BOOTSTRAP_SERVERS": "env-broker:9092"}):
            config = load_config(temp_config_file)
            assert config.kafka.bootstrap_servers == "env-broker:9092"

    def test_env_override_flink_parallelism(self, temp_config_file: str) -> None:
        with mock.patch.dict(os.environ, {"ETL_FLINK_PARALLELISM": "8"}):
            config = load_config(temp_config_file)
            assert config.flink.parallelism == 8

    def test_env_override_delta(self, temp_config_file: str) -> None:
        with mock.patch.dict(os.environ, {"ETL_DELTA_TABLE_PATH": "/env/delta"}):
            config = load_config(temp_config_file)
            assert config.delta.table_path == "/env/delta"

    def test_env_override_log_level(self, temp_config_file: str) -> None:
        with mock.patch.dict(os.environ, {"ETL_LOG_LEVEL": "WARNING"}):
            config = load_config(temp_config_file)
            assert config.logging.level == "WARNING"

    def test_config_path_from_env(self, temp_config_file: str) -> None:
        with mock.patch.dict(os.environ, {"ETL_CONFIG_PATH": temp_config_file}):
            config = load_config()
            assert config.kafka.topic == "test-events"
