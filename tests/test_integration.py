"""Integration tests for the end-to-end ETL pipeline flow."""

from __future__ import annotations

import json

from etl.config import DeltaConfig
from etl.delta_sink import DeltaSink
from etl.flink_pipeline import EventParseMapFunction
from etl.schemas import ProcessedEvent
from etl.transformations import batch_transform


class TestEndToEndFlow:
    """Tests that simulate the full pipeline flow without Kafka/Flink infrastructure."""

    def test_raw_json_to_delta(self, tmp_path: str) -> None:
        """Simulate: raw JSON → parse → transform → write to Delta."""
        raw_events = [
            json.dumps(
                {
                    "event_id": f"e2e-{i:03d}",
                    "event_type": "api_call",
                    "timestamp": f"2024-03-{15 + i}T08:00:00Z",
                    "source": "gateway",
                    "payload": {"endpoint": f"/api/v1/resource/{i}", "status": 200},
                }
            )
            for i in range(10)
        ]

        # Step 1: Parse and transform
        processed = batch_transform(raw_events)
        assert len(processed) == 10

        # Step 2: Write to Delta
        delta_config = DeltaConfig(
            table_path=f"{tmp_path}/e2e_delta",
            partition_columns=["event_date"],
            batch_size=100,
        )
        sink = DeltaSink(delta_config)
        written = sink.write_batch(processed)
        assert written == 10

        # Step 3: Read back and verify
        table = sink.read_table()
        assert len(table) == 10
        ids = sorted(table.column("event_id").to_pylist())
        assert ids[0] == "e2e-000"
        assert ids[-1] == "e2e-009"

    def test_flink_map_to_delta(self, tmp_path: str) -> None:
        """Simulate: Flink map function output → Delta sink."""
        mapper = EventParseMapFunction()

        raw_events = [
            json.dumps(
                {
                    "event_id": f"flink-{i:03d}",
                    "event_type": "user_action",
                    "timestamp": "2024-02-20T14:00:00Z",
                    "source": "mobile-app",
                    "payload": {"action": "tap", "screen": f"screen_{i}"},
                }
            )
            for i in range(5)
        ]

        # Process through Flink map
        mapped_results = [mapper.map(raw) for raw in raw_events]
        valid_events = []
        for result in mapped_results:
            data = json.loads(result)
            if not data.get("_error"):
                valid_events.append(ProcessedEvent(**data))

        assert len(valid_events) == 5

        # Write to Delta
        delta_config = DeltaConfig(
            table_path=f"{tmp_path}/flink_delta",
            partition_columns=["event_date"],
            batch_size=100,
        )
        sink = DeltaSink(delta_config)
        sink.write_batch(valid_events)

        table = sink.read_table()
        assert len(table) == 5
        sources = table.column("source").to_pylist()
        assert all(s == "mobile-app" for s in sources)

    def test_mixed_valid_invalid_events(self, tmp_path: str) -> None:
        """End-to-end with a mix of valid and invalid events."""
        raw_events = [
            json.dumps(
                {
                    "event_id": "valid-001",
                    "event_type": "click",
                    "timestamp": "2024-01-15T10:00:00Z",
                    "source": "web",
                    "payload": {},
                }
            ),
            "invalid json",
            json.dumps({"incomplete": True}),
            json.dumps(
                {
                    "event_id": "valid-002",
                    "event_type": "purchase",
                    "timestamp": "2024-01-15T11:00:00Z",
                    "source": "mobile",
                    "payload": {"amount": 50},
                }
            ),
        ]

        processed = batch_transform(raw_events)
        assert len(processed) == 2

        delta_config = DeltaConfig(
            table_path=f"{tmp_path}/mixed_delta",
            partition_columns=["event_date"],
            batch_size=100,
        )
        sink = DeltaSink(delta_config)
        sink.write_batch(processed)

        table = sink.read_table()
        assert len(table) == 2
        types = sorted(table.column("event_type").to_pylist())
        assert types == ["click", "purchase"]

    def test_multiple_partitions(self, tmp_path: str) -> None:
        """Events spanning multiple dates create separate partitions."""
        raw_events = [
            json.dumps(
                {
                    "event_id": f"part-{i:03d}",
                    "event_type": "click",
                    "timestamp": f"2024-01-{15 + i}T10:00:00Z",
                    "source": "web",
                    "payload": {},
                }
            )
            for i in range(3)
        ]

        processed = batch_transform(raw_events)
        delta_config = DeltaConfig(
            table_path=f"{tmp_path}/partition_delta",
            partition_columns=["event_date"],
            batch_size=100,
        )
        sink = DeltaSink(delta_config)
        sink.write_batch(processed)

        table = sink.read_table()
        dates = set(table.column("event_date").to_pylist())
        assert dates == {"2024-01-15", "2024-01-16", "2024-01-17"}

    def test_large_batch(self, tmp_path: str) -> None:
        """Handles a larger batch of events."""
        raw_events = [
            json.dumps(
                {
                    "event_id": f"bulk-{i:05d}",
                    "event_type": "metric",
                    "timestamp": "2024-06-01T12:00:00Z",
                    "source": "monitoring",
                    "payload": {"cpu": 45.2, "mem": 72.1, "index": i},
                }
            )
            for i in range(500)
        ]

        processed = batch_transform(raw_events)
        assert len(processed) == 500

        delta_config = DeltaConfig(
            table_path=f"{tmp_path}/bulk_delta",
            partition_columns=["event_date"],
            batch_size=1000,
        )
        sink = DeltaSink(delta_config)
        sink.write_batch(processed)

        table = sink.read_table()
        assert len(table) == 500
