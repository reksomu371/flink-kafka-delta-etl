"""Tests for Delta Lake sink."""

from __future__ import annotations

from datetime import datetime

import pyarrow as pa
from deltalake import DeltaTable

from etl.config import DeltaConfig
from etl.delta_sink import DeltaSink
from etl.schemas import ProcessedEvent


def _make_events(count: int, date: str = "2024-01-15", hour: int = 10) -> list:
    """Helper to create a list of ProcessedEvent instances."""
    return [
        ProcessedEvent(
            event_id=f"evt-{i:03d}",
            event_type="click",
            timestamp=datetime(2024, 1, 15, hour, 0, 0),
            source="web-app",
            payload_json=f'{{"index": {i}}}',
            event_date=date,
            event_hour=hour,
            processed_at=datetime(2024, 1, 15, hour, 0, 5),
            ingestion_status="success",
        )
        for i in range(count)
    ]


class TestDeltaSink:
    def test_init(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        assert sink.table_path is not None

    def test_table_not_exists_initially(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        assert not sink.table_exists()

    def test_write_single_batch(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        events = _make_events(3)
        written = sink.write_batch(events)
        assert written == 3
        assert sink.table_exists()

    def test_write_empty_batch(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        written = sink.write_batch([])
        assert written == 0

    def test_write_multiple_batches(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        sink.write_batch(_make_events(3))
        sink.write_batch(_make_events(2, date="2024-01-16"))
        table = sink.read_table()
        assert len(table) == 5

    def test_read_table(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        sink.write_batch(_make_events(5))
        table = sink.read_table()
        assert isinstance(table, pa.Table)
        assert len(table) == 5
        assert "event_id" in table.column_names

    def test_get_table_info_no_table(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        info = sink.get_table_info()
        assert info["exists"] is False

    def test_get_table_info_with_data(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        sink.write_batch(_make_events(3))
        info = sink.get_table_info()
        assert info["exists"] is True
        assert info["version"] >= 0
        assert info["files"] > 0

    def test_partition_by_event_date(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        events = _make_events(2, date="2024-01-15") + _make_events(2, date="2024-01-16")
        sink.write_batch(events)
        dt = DeltaTable(sink.table_path)
        table = dt.to_pyarrow_table()
        dates = table.column("event_date").to_pylist()
        assert set(dates) == {"2024-01-15", "2024-01-16"}

    def test_data_integrity(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        events = _make_events(3)
        sink.write_batch(events)
        table = sink.read_table()
        ids = sorted(table.column("event_id").to_pylist())
        assert ids == ["evt-000", "evt-001", "evt-002"]
        sources = table.column("source").to_pylist()
        assert all(s == "web-app" for s in sources)


class TestDeltaSinkEventsToArrow:
    def test_arrow_conversion(self, delta_config: DeltaConfig) -> None:
        sink = DeltaSink(delta_config)
        events = _make_events(2)
        arrow_table = sink._events_to_arrow(events)
        assert isinstance(arrow_table, pa.Table)
        assert len(arrow_table) == 2
        assert arrow_table.schema.names == [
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
