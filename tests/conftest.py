"""Shared test fixtures for the ETL pipeline tests."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Generator
from datetime import datetime

import pytest

from etl.config import DeltaConfig, FlinkConfig, KafkaConfig, PipelineConfig
from etl.schemas import IngestEvent, ProcessedEvent


@pytest.fixture
def sample_event_dict() -> dict:
    """Return a valid event dictionary."""
    return {
        "event_id": "evt-001",
        "event_type": "user_login",
        "timestamp": "2024-01-15T10:30:00Z",
        "source": "auth-service",
        "payload": {"user_id": "u-123", "ip": "10.0.0.1"},
        "metadata": {"region": "us-west-2"},
    }


@pytest.fixture
def sample_event_json(sample_event_dict: dict) -> str:
    """Return a valid event as a JSON string."""
    return json.dumps(sample_event_dict)


@pytest.fixture
def sample_ingest_event() -> IngestEvent:
    """Return a validated IngestEvent instance."""
    return IngestEvent(
        event_id="evt-001",
        event_type="user_login",
        timestamp=datetime(2024, 1, 15, 10, 30, 0),
        source="auth-service",
        payload={"user_id": "u-123", "ip": "10.0.0.1"},
        metadata={"region": "us-west-2"},
    )


@pytest.fixture
def sample_processed_event() -> ProcessedEvent:
    """Return a ProcessedEvent instance."""
    return ProcessedEvent(
        event_id="evt-001",
        event_type="user_login",
        timestamp=datetime(2024, 1, 15, 10, 30, 0),
        source="auth-service",
        payload_json='{"user_id": "u-123", "ip": "10.0.0.1"}',
        event_date="2024-01-15",
        event_hour=10,
        processed_at=datetime(2024, 1, 15, 10, 30, 5),
        ingestion_status="success",
    )


@pytest.fixture
def batch_event_dicts() -> list:
    """Return a list of event dictionaries for batch testing."""
    events = []
    for i in range(5):
        events.append(
            {
                "event_id": f"evt-{i:03d}",
                "event_type": "click" if i % 2 == 0 else "page_view",
                "timestamp": f"2024-01-15T{10 + i}:00:00Z",
                "source": "web-app",
                "payload": {"page": f"/page-{i}", "session_id": f"sess-{i}"},
            }
        )
    return events


@pytest.fixture
def batch_event_jsons(batch_event_dicts: list) -> list:
    """Return a list of event JSON strings."""
    return [json.dumps(e) for e in batch_event_dicts]


@pytest.fixture
def kafka_config() -> KafkaConfig:
    """Return a test KafkaConfig."""
    return KafkaConfig(
        bootstrap_servers="localhost:9092",
        topic="test-topic",
        group_id="test-group",
        auto_offset_reset="earliest",
    )


@pytest.fixture
def flink_config() -> FlinkConfig:
    """Return a test FlinkConfig."""
    return FlinkConfig(parallelism=1, checkpoint_interval_ms=5000)


@pytest.fixture
def delta_config(tmp_path: str) -> DeltaConfig:
    """Return a test DeltaConfig with a temporary path."""
    return DeltaConfig(
        table_path=str(tmp_path) + "/delta_test",
        partition_columns=["event_date"],
        write_mode="append",
        batch_size=2,
    )


@pytest.fixture
def pipeline_config(
    kafka_config: KafkaConfig,
    flink_config: FlinkConfig,
    delta_config: DeltaConfig,
) -> PipelineConfig:
    """Return a complete test PipelineConfig."""
    return PipelineConfig(
        kafka=kafka_config,
        flink=flink_config,
        delta=delta_config,
    )


@pytest.fixture
def temp_config_file() -> Generator[str, None, None]:
    """Create a temporary YAML config file."""
    config_content = """
kafka:
  bootstrap_servers: "test-broker:9092"
  topic: "test-events"
  group_id: "test-consumer-group"
  auto_offset_reset: "latest"

flink:
  parallelism: 2
  checkpoint_interval_ms: 30000
  checkpoint_dir: "file:///tmp/test-checkpoints"

delta:
  table_path: "/tmp/test-delta"
  partition_columns:
    - "event_date"
  write_mode: "append"
  batch_size: 500

logging:
  level: "DEBUG"
  format: "json"
"""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write(config_content)
        path = f.name

    yield path
    os.unlink(path)
