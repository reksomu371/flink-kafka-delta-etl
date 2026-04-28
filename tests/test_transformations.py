"""Tests for data transformation logic."""

from __future__ import annotations

import json
from datetime import datetime

from etl.schemas import IngestEvent
from etl.transformations import (
    batch_transform,
    enrich_payload,
    filter_events,
    parse_raw_event,
    transform_event,
)


class TestParseRawEvent:
    def test_valid_json(self, sample_event_json: str) -> None:
        event = parse_raw_event(sample_event_json)
        assert event is not None
        assert event.event_id == "evt-001"
        assert event.event_type == "user_login"

    def test_invalid_json(self) -> None:
        result = parse_raw_event("not valid json")
        assert result is None

    def test_missing_required_field(self) -> None:
        data = json.dumps({"event_type": "click"})
        result = parse_raw_event(data)
        assert result is None

    def test_empty_string(self) -> None:
        result = parse_raw_event("")
        assert result is None

    def test_valid_minimal_event(self) -> None:
        data = json.dumps(
            {
                "event_id": "evt-100",
                "event_type": "click",
                "timestamp": "2024-06-01T12:00:00Z",
                "source": "app",
            }
        )
        event = parse_raw_event(data)
        assert event is not None
        assert event.event_id == "evt-100"
        assert event.payload == {}


class TestTransformEvent:
    def test_basic_transform(self, sample_ingest_event: IngestEvent) -> None:
        result = transform_event(sample_ingest_event)
        assert result.event_id == "evt-001"
        assert result.event_type == "user_login"
        assert result.event_date == "2024-01-15"
        assert result.event_hour == 10
        assert result.ingestion_status == "success"

    def test_payload_serialized(self, sample_ingest_event: IngestEvent) -> None:
        result = transform_event(sample_ingest_event)
        payload = json.loads(result.payload_json)
        assert payload["user_id"] == "u-123"

    def test_processed_at_set(self, sample_ingest_event: IngestEvent) -> None:
        result = transform_event(sample_ingest_event)
        assert result.processed_at is not None
        assert isinstance(result.processed_at, datetime)

    def test_event_hour_midnight(self) -> None:
        event = IngestEvent(
            event_id="evt-010",
            event_type="click",
            timestamp=datetime(2024, 1, 15, 0, 0, 0),
            source="app",
            payload={},
        )
        result = transform_event(event)
        assert result.event_hour == 0
        assert result.event_date == "2024-01-15"

    def test_event_hour_late_night(self) -> None:
        event = IngestEvent(
            event_id="evt-011",
            event_type="click",
            timestamp=datetime(2024, 1, 15, 23, 59, 59),
            source="app",
            payload={},
        )
        result = transform_event(event)
        assert result.event_hour == 23


class TestEnrichPayload:
    def test_adds_enrichment_fields(self) -> None:
        payload = {"key": "value"}
        enriched = enrich_payload(payload, "test-source")
        assert enriched["key"] == "value"
        assert enriched["_source_system"] == "test-source"
        assert "_enriched_at" in enriched

    def test_does_not_mutate_original(self) -> None:
        payload = {"key": "value"}
        enrich_payload(payload, "test")
        assert "_source_system" not in payload

    def test_empty_payload(self) -> None:
        enriched = enrich_payload({}, "test")
        assert enriched["_source_system"] == "test"


class TestFilterEvents:
    def test_filter_by_type(self) -> None:
        events = [
            IngestEvent(
                event_id=f"evt-{i}",
                event_type=t,
                timestamp=datetime(2024, 1, 15),
                source="app",
                payload={},
            )
            for i, t in enumerate(["click", "page_view", "click", "purchase"])
        ]
        filtered = filter_events(events, ["click"])
        assert len(filtered) == 2
        assert all(e.event_type == "click" for e in filtered)

    def test_filter_case_insensitive_type_names(self) -> None:
        events = [
            IngestEvent(
                event_id="evt-0",
                event_type="Click",
                timestamp=datetime(2024, 1, 15),
                source="app",
                payload={},
            )
        ]
        filtered = filter_events(events, ["click"])
        assert len(filtered) == 1

    def test_filter_no_match(self) -> None:
        events = [
            IngestEvent(
                event_id="evt-0",
                event_type="click",
                timestamp=datetime(2024, 1, 15),
                source="app",
                payload={},
            )
        ]
        filtered = filter_events(events, ["purchase"])
        assert len(filtered) == 0

    def test_filter_empty_list(self) -> None:
        filtered = filter_events([], ["click"])
        assert len(filtered) == 0

    def test_filter_multiple_types(self) -> None:
        events = [
            IngestEvent(
                event_id=f"evt-{i}",
                event_type=t,
                timestamp=datetime(2024, 1, 15),
                source="app",
                payload={},
            )
            for i, t in enumerate(["click", "page_view", "purchase"])
        ]
        filtered = filter_events(events, ["click", "purchase"])
        assert len(filtered) == 2


class TestBatchTransform:
    def test_batch_all_valid(self, batch_event_jsons: list) -> None:
        results = batch_transform(batch_event_jsons)
        assert len(results) == 5
        assert all(r.ingestion_status == "success" for r in results)

    def test_batch_with_invalid(self, batch_event_jsons: list) -> None:
        messages = [*batch_event_jsons, "invalid json", '{"bad": "data"}']
        results = batch_transform(messages)
        assert len(results) == 5

    def test_batch_all_invalid(self) -> None:
        results = batch_transform(["bad1", "bad2", "bad3"])
        assert len(results) == 0

    def test_batch_empty(self) -> None:
        results = batch_transform([])
        assert len(results) == 0

    def test_batch_preserves_order(self, batch_event_jsons: list) -> None:
        results = batch_transform(batch_event_jsons)
        ids = [r.event_id for r in results]
        assert ids == ["evt-000", "evt-001", "evt-002", "evt-003", "evt-004"]
