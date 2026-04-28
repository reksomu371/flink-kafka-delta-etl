"""Tests for data schemas and models."""

from __future__ import annotations

from datetime import datetime

import pyarrow as pa
import pytest

from etl.schemas import DELTA_SCHEMA, IngestEvent, ProcessedEvent


class TestIngestEvent:
    def test_valid_event(self, sample_event_dict: dict) -> None:
        event = IngestEvent(**sample_event_dict)
        assert event.event_id == "evt-001"
        assert event.event_type == "user_login"
        assert event.source == "auth-service"

    def test_event_type_normalization(self) -> None:
        event = IngestEvent(
            event_id="evt-002",
            event_type="  USER_LOGIN  ",
            timestamp=datetime(2024, 1, 15),
            source="test",
            payload={},
        )
        assert event.event_type == "user_login"

    def test_source_trimmed(self) -> None:
        event = IngestEvent(
            event_id="evt-003",
            event_type="click",
            timestamp=datetime(2024, 1, 15),
            source="  web-app  ",
            payload={},
        )
        assert event.source == "web-app"

    def test_empty_event_type_raises(self) -> None:
        with pytest.raises(ValueError, match="event_type must not be empty"):
            IngestEvent(
                event_id="evt-004",
                event_type="   ",
                timestamp=datetime(2024, 1, 15),
                source="test",
                payload={},
            )

    def test_empty_source_raises(self) -> None:
        with pytest.raises(ValueError, match="source must not be empty"):
            IngestEvent(
                event_id="evt-005",
                event_type="click",
                timestamp=datetime(2024, 1, 15),
                source="   ",
                payload={},
            )

    def test_missing_required_fields(self) -> None:
        with pytest.raises(ValueError):
            IngestEvent(event_type="click", timestamp=datetime.now(), source="test")  # type: ignore[call-arg]

    def test_optional_metadata(self) -> None:
        event = IngestEvent(
            event_id="evt-006",
            event_type="click",
            timestamp=datetime(2024, 1, 15),
            source="test",
            payload={},
        )
        assert event.metadata is None

    def test_payload_default(self) -> None:
        event = IngestEvent(
            event_id="evt-007",
            event_type="click",
            timestamp=datetime(2024, 1, 15),
            source="test",
        )
        assert event.payload == {}


class TestProcessedEvent:
    def test_valid_processed_event(self) -> None:
        event = ProcessedEvent(
            event_id="evt-001",
            event_type="click",
            timestamp=datetime(2024, 1, 15, 10, 30),
            source="web-app",
            payload_json='{"key": "value"}',
            event_date="2024-01-15",
            event_hour=10,
        )
        assert event.event_date == "2024-01-15"
        assert event.event_hour == 10
        assert event.ingestion_status == "success"

    def test_processed_at_default(self) -> None:
        event = ProcessedEvent(
            event_id="evt-001",
            event_type="click",
            timestamp=datetime(2024, 1, 15, 10, 30),
            source="web-app",
            payload_json="{}",
            event_date="2024-01-15",
            event_hour=10,
        )
        assert event.processed_at is not None

    def test_model_dump_json(self, sample_processed_event: ProcessedEvent) -> None:
        json_str = sample_processed_event.model_dump_json()
        assert "evt-001" in json_str
        assert "user_login" in json_str


class TestDeltaSchema:
    def test_schema_fields(self) -> None:
        field_names = [f.name for f in DELTA_SCHEMA]
        expected = [
            "event_id",
            "event_type",
            "timestamp",
            "source",
            "payload_json",
            "event_date",
            "event_hour",
            "processed_at",
            "ingestion_status",
        ]
        assert field_names == expected

    def test_schema_types(self) -> None:
        assert DELTA_SCHEMA.field("event_id").type == pa.string()
        assert DELTA_SCHEMA.field("timestamp").type == pa.timestamp("us")
        assert DELTA_SCHEMA.field("event_hour").type == pa.int32()

    def test_non_nullable_fields(self) -> None:
        for field in DELTA_SCHEMA:
            assert not field.nullable, f"Field {field.name} should be non-nullable"
