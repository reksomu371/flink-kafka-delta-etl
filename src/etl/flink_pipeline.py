"""Apache Flink streaming pipeline orchestration."""

from __future__ import annotations

import json

import structlog
from pyflink.common import Types
from pyflink.datastream import (
    MapFunction,
    RuntimeContext,
    StreamExecutionEnvironment,
)
from pyflink.datastream.functions import SinkFunction

from etl.config import PipelineConfig
from etl.delta_sink import DeltaSink
from etl.schemas import ProcessedEvent
from etl.transformations import parse_raw_event, transform_event

logger = structlog.get_logger(__name__)


class EventParseMapFunction(MapFunction):  # type: ignore[misc]
    """Flink MapFunction that parses raw JSON into processed event JSON."""

    def map(self, value: str) -> str:
        event = parse_raw_event(value)
        if event is None:
            return json.dumps({"_error": True, "_raw": value[:500]})
        processed = transform_event(event)
        return processed.model_dump_json()


class DeltaLakeSinkFunction(SinkFunction):  # type: ignore[misc]
    """Flink SinkFunction that buffers events and writes batches to Delta Lake."""

    def __init__(self, config: PipelineConfig) -> None:
        self._delta_config = config.delta
        self._batch_size = config.delta.batch_size
        self._buffer: list[ProcessedEvent] = []
        self._sink: DeltaSink | None = None

    def open(self, runtime_context: RuntimeContext) -> None:
        self._sink = DeltaSink(self._delta_config)
        self._buffer = []

    def invoke(self, value: str, context: SinkFunction.Context) -> None:
        try:
            data = json.loads(value)
        except json.JSONDecodeError:
            logger.warning("invalid_json_in_sink", value=value[:200])
            return

        if data.get("_error"):
            logger.debug("skipping_error_event")
            return

        try:
            event = ProcessedEvent(**data)
            self._buffer.append(event)
        except Exception:
            logger.warning("invalid_processed_event", data=str(data)[:200])
            return

        if len(self._buffer) >= self._batch_size:
            self._flush()

    def close(self) -> None:
        if self._buffer:
            self._flush()

    def _flush(self) -> None:
        if not self._buffer or self._sink is None:
            return
        count = self._sink.write_batch(self._buffer)
        logger.info("sink_flushed", count=count)
        self._buffer = []


def create_flink_env(config: PipelineConfig) -> StreamExecutionEnvironment:
    """Create and configure a Flink StreamExecutionEnvironment.

    Args:
        config: Pipeline configuration.

    Returns:
        Configured StreamExecutionEnvironment.
    """
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(config.flink.parallelism)

    checkpoint_cfg = env.get_checkpoint_config()
    checkpoint_cfg.set_checkpoint_interval(config.flink.checkpoint_interval_ms)
    checkpoint_cfg.set_checkpoint_storage_dir(config.flink.checkpoint_dir)

    logger.info(
        "flink_env_created",
        parallelism=config.flink.parallelism,
        checkpoint_interval=config.flink.checkpoint_interval_ms,
    )
    return env


def build_pipeline(env: StreamExecutionEnvironment, config: PipelineConfig) -> None:
    """Assemble the full Flink pipeline: Kafka source → transform → Delta sink.

    Args:
        env: Flink execution environment.
        config: Pipeline configuration.
    """
    from etl.kafka_source import attach_kafka_source

    raw_stream = attach_kafka_source(env, config.kafka)

    processed_stream = raw_stream.map(
        EventParseMapFunction(),
        output_type=Types.STRING(),
    )

    processed_stream.add_sink(DeltaLakeSinkFunction(config))

    logger.info("pipeline_built", topic=config.kafka.topic, delta_path=config.delta.table_path)
