"""Tests for Flink pipeline components."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

from etl.config import DeltaConfig, FlinkConfig, KafkaConfig, PipelineConfig
from etl.flink_pipeline import DeltaLakeSinkFunction, EventParseMapFunction


class TestEventParseMapFunction:
    def setup_method(self) -> None:
        self.mapper = EventParseMapFunction()

    def test_valid_event(self) -> None:
        raw = json.dumps(
            {
                "event_id": "evt-001",
                "event_type": "click",
                "timestamp": "2024-01-15T10:00:00Z",
                "source": "app",
                "payload": {"key": "val"},
            }
        )
        result = self.mapper.map(raw)
        data = json.loads(result)
        assert data["event_id"] == "evt-001"
        assert data["event_type"] == "click"
        assert data["event_date"] == "2024-01-15"
        assert data["event_hour"] == 10
        assert data["ingestion_status"] == "success"

    def test_invalid_json(self) -> None:
        result = self.mapper.map("not json")
        data = json.loads(result)
        assert data["_error"] is True

    def test_missing_fields(self) -> None:
        raw = json.dumps({"event_type": "click"})
        result = self.mapper.map(raw)
        data = json.loads(result)
        assert data["_error"] is True

    def test_preserves_payload(self) -> None:
        raw = json.dumps(
            {
                "event_id": "evt-002",
                "event_type": "purchase",
                "timestamp": "2024-06-01T14:30:00Z",
                "source": "shop",
                "payload": {"amount": 99.99, "currency": "USD"},
            }
        )
        result = self.mapper.map(raw)
        data = json.loads(result)
        payload = json.loads(data["payload_json"])
        assert payload["amount"] == 99.99
        assert payload["currency"] == "USD"


class TestDeltaLakeSinkFunction:
    def _make_config(self, tmp_path: str) -> PipelineConfig:
        return PipelineConfig(
            kafka=KafkaConfig(),
            flink=FlinkConfig(),
            delta=DeltaConfig(
                table_path=f"{tmp_path}/delta_sink_test",
                batch_size=2,
            ),
        )

    def test_init(self, tmp_path: str) -> None:
        config = self._make_config(str(tmp_path))
        sink_fn = DeltaLakeSinkFunction(config)
        assert sink_fn._batch_size == 2

    def test_open_initializes_sink(self, tmp_path: str) -> None:
        config = self._make_config(str(tmp_path))
        sink_fn = DeltaLakeSinkFunction(config)
        mock_ctx = MagicMock()
        sink_fn.open(mock_ctx)
        assert sink_fn._sink is not None
        assert sink_fn._buffer == []

    def test_invoke_buffers_events(self, tmp_path: str) -> None:
        config = self._make_config(str(tmp_path))
        sink_fn = DeltaLakeSinkFunction(config)
        mock_ctx = MagicMock()
        sink_fn.open(mock_ctx)

        event_data = {
            "event_id": "evt-001",
            "event_type": "click",
            "timestamp": "2024-01-15T10:00:00",
            "source": "app",
            "payload_json": "{}",
            "event_date": "2024-01-15",
            "event_hour": 10,
            "processed_at": "2024-01-15T10:00:05",
            "ingestion_status": "success",
        }
        sink_fn.invoke(json.dumps(event_data), MagicMock())
        assert len(sink_fn._buffer) == 1

    def test_invoke_skips_error_events(self, tmp_path: str) -> None:
        config = self._make_config(str(tmp_path))
        sink_fn = DeltaLakeSinkFunction(config)
        mock_ctx = MagicMock()
        sink_fn.open(mock_ctx)

        error_data = {"_error": True, "_raw": "bad data"}
        sink_fn.invoke(json.dumps(error_data), MagicMock())
        assert len(sink_fn._buffer) == 0

    def test_invoke_skips_invalid_json(self, tmp_path: str) -> None:
        config = self._make_config(str(tmp_path))
        sink_fn = DeltaLakeSinkFunction(config)
        mock_ctx = MagicMock()
        sink_fn.open(mock_ctx)

        sink_fn.invoke("not json", MagicMock())
        assert len(sink_fn._buffer) == 0

    def test_flush_on_batch_size(self, tmp_path: str) -> None:
        config = self._make_config(str(tmp_path))
        sink_fn = DeltaLakeSinkFunction(config)
        mock_ctx = MagicMock()
        sink_fn.open(mock_ctx)

        for i in range(2):
            event_data = {
                "event_id": f"evt-{i:03d}",
                "event_type": "click",
                "timestamp": "2024-01-15T10:00:00",
                "source": "app",
                "payload_json": "{}",
                "event_date": "2024-01-15",
                "event_hour": 10,
                "processed_at": "2024-01-15T10:00:05",
                "ingestion_status": "success",
            }
            sink_fn.invoke(json.dumps(event_data), MagicMock())

        # After batch_size=2 events, buffer should be flushed
        assert len(sink_fn._buffer) == 0

    def test_close_flushes_remaining(self, tmp_path: str) -> None:
        config = self._make_config(str(tmp_path))
        sink_fn = DeltaLakeSinkFunction(config)
        mock_ctx = MagicMock()
        sink_fn.open(mock_ctx)

        event_data = {
            "event_id": "evt-001",
            "event_type": "click",
            "timestamp": "2024-01-15T10:00:00",
            "source": "app",
            "payload_json": "{}",
            "event_date": "2024-01-15",
            "event_hour": 10,
            "processed_at": "2024-01-15T10:00:05",
            "ingestion_status": "success",
        }
        sink_fn.invoke(json.dumps(event_data), MagicMock())
        assert len(sink_fn._buffer) == 1

        sink_fn.close()
        assert len(sink_fn._buffer) == 0
