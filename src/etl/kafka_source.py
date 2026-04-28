"""Kafka source configuration for the Flink pipeline."""

from __future__ import annotations

import structlog
from pyflink.common import SimpleStringSchema, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaSource,
)

from etl.config import KafkaConfig

logger = structlog.get_logger(__name__)


def build_kafka_source(config: KafkaConfig) -> KafkaSource:
    """Build a Flink KafkaSource from configuration.

    Args:
        config: Kafka configuration parameters.

    Returns:
        Configured KafkaSource instance.
    """
    offset_initializer = _get_offset_initializer(config.auto_offset_reset)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(config.bootstrap_servers)
        .set_topics(config.topic)
        .set_group_id(config.group_id)
        .set_starting_offsets(offset_initializer)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    logger.info(
        "kafka_source_built",
        bootstrap_servers=config.bootstrap_servers,
        topic=config.topic,
        group_id=config.group_id,
    )
    return source


def attach_kafka_source(
    env: StreamExecutionEnvironment, config: KafkaConfig
) -> pyflink.datastream.DataStream:  # type: ignore[name-defined]  # noqa: F821
    """Attach a Kafka source to a Flink execution environment.

    Args:
        env: Flink StreamExecutionEnvironment.
        config: Kafka configuration.

    Returns:
        DataStream of raw JSON strings from Kafka.
    """
    source = build_kafka_source(config)
    return env.from_source(
        source=source,
        watermark_strategy=WatermarkStrategy.no_watermarks(),
        source_name="kafka-etl-source",
    )


def _get_offset_initializer(offset_reset: str) -> KafkaOffsetsInitializer:
    """Map offset reset policy string to KafkaOffsetsInitializer.

    Args:
        offset_reset: One of 'earliest', 'latest', or 'committed'.

    Returns:
        Corresponding KafkaOffsetsInitializer.
    """
    mapping = {
        "earliest": KafkaOffsetsInitializer.earliest,
        "latest": KafkaOffsetsInitializer.latest,
        "committed": KafkaOffsetsInitializer.committed_offsets,
    }
    initializer_fn = mapping.get(offset_reset)
    if initializer_fn is None:
        logger.warning("unknown_offset_reset", value=offset_reset, fallback="earliest")
        return KafkaOffsetsInitializer.earliest()
    return initializer_fn()
