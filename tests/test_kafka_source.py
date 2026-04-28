"""Tests for Kafka source configuration."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from etl.config import KafkaConfig
from etl.kafka_source import _get_offset_initializer, build_kafka_source


class TestGetOffsetInitializer:
    @patch("etl.kafka_source.KafkaOffsetsInitializer")
    def test_earliest(self, mock_initializer: MagicMock) -> None:
        mock_initializer.earliest.return_value = "earliest_init"
        result = _get_offset_initializer("earliest")
        mock_initializer.earliest.assert_called_once()
        assert result == "earliest_init"

    @patch("etl.kafka_source.KafkaOffsetsInitializer")
    def test_latest(self, mock_initializer: MagicMock) -> None:
        mock_initializer.latest.return_value = "latest_init"
        result = _get_offset_initializer("latest")
        mock_initializer.latest.assert_called_once()
        assert result == "latest_init"

    @patch("etl.kafka_source.KafkaOffsetsInitializer")
    def test_committed(self, mock_initializer: MagicMock) -> None:
        mock_initializer.committed_offsets.return_value = "committed_init"
        result = _get_offset_initializer("committed")
        mock_initializer.committed_offsets.assert_called_once()
        assert result == "committed_init"

    @patch("etl.kafka_source.KafkaOffsetsInitializer")
    def test_unknown_fallback(self, mock_initializer: MagicMock) -> None:
        mock_initializer.earliest.return_value = "earliest_init"
        result = _get_offset_initializer("unknown_value")
        mock_initializer.earliest.assert_called_once()
        assert result == "earliest_init"


class TestBuildKafkaSource:
    @patch("etl.kafka_source.KafkaSource")
    @patch("etl.kafka_source._get_offset_initializer")
    def test_builds_source(
        self,
        mock_offset: MagicMock,
        mock_kafka_source: MagicMock,
    ) -> None:
        mock_offset.return_value = "test_offset"
        mock_builder = MagicMock()
        mock_kafka_source.builder.return_value = mock_builder
        mock_builder.set_bootstrap_servers.return_value = mock_builder
        mock_builder.set_topics.return_value = mock_builder
        mock_builder.set_group_id.return_value = mock_builder
        mock_builder.set_starting_offsets.return_value = mock_builder
        mock_builder.set_value_only_deserializer.return_value = mock_builder
        mock_builder.build.return_value = "kafka_source"

        config = KafkaConfig(
            bootstrap_servers="test:9092",
            topic="test-topic",
            group_id="test-group",
        )
        result = build_kafka_source(config)

        mock_builder.set_bootstrap_servers.assert_called_once_with("test:9092")
        mock_builder.set_topics.assert_called_once_with("test-topic")
        mock_builder.set_group_id.assert_called_once_with("test-group")
        assert result == "kafka_source"
