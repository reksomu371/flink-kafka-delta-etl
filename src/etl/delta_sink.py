"""Delta Lake sink for writing processed events."""

from __future__ import annotations

import os
from datetime import datetime

import pyarrow as pa  # type: ignore[import-untyped]
import structlog
from deltalake import DeltaTable, write_deltalake

from etl.config import DeltaConfig
from etl.schemas import DELTA_SCHEMA, ProcessedEvent

logger = structlog.get_logger(__name__)


class DeltaSink:
    """Manages writing processed events to a Delta Lake table."""

    def __init__(self, config: DeltaConfig) -> None:
        self._config = config
        self._table_path = os.path.abspath(config.table_path)
        self._write_count = 0
        self._last_optimize: datetime | None = None

    @property
    def table_path(self) -> str:
        return self._table_path

    def write_batch(self, events: list[ProcessedEvent]) -> int:
        """Write a batch of processed events to the Delta table.

        Args:
            events: List of ProcessedEvent to write.

        Returns:
            Number of events written.
        """
        if not events:
            logger.debug("skip_empty_batch")
            return 0

        table = self._events_to_arrow(events)
        write_mode = self._config.write_mode

        try:
            write_deltalake(  # type: ignore[call-overload]
                self._table_path,
                table,
                mode=write_mode,
                schema=DELTA_SCHEMA,
                partition_by=self._config.partition_columns,
            )
            self._write_count += len(events)
            logger.info(
                "delta_batch_written",
                count=len(events),
                total_written=self._write_count,
                path=self._table_path,
            )
        except Exception:
            logger.exception("delta_write_failed", count=len(events))
            raise

        self._maybe_optimize()
        return len(events)

    def read_table(self) -> pa.Table:
        """Read the entire Delta table.

        Returns:
            PyArrow Table with all data.
        """
        dt = DeltaTable(self._table_path)
        return dt.to_pyarrow_table()

    def table_exists(self) -> bool:
        """Check if the Delta table exists at the configured path."""
        try:
            DeltaTable(self._table_path)
            return True
        except Exception:
            return False

    def get_table_info(self) -> dict:  # type: ignore[type-arg]
        """Get metadata about the Delta table.

        Returns:
            Dictionary with table version, file count, and row count info.
        """
        if not self.table_exists():
            return {"exists": False}

        dt = DeltaTable(self._table_path)
        return {
            "exists": True,
            "version": dt.version(),
            "files": len(dt.files()),
            "path": self._table_path,
        }

    def _events_to_arrow(self, events: list[ProcessedEvent]) -> pa.Table:
        """Convert a list of ProcessedEvent to a PyArrow Table."""
        rows: dict[str, list[object]] = {
            "event_id": [],
            "event_type": [],
            "timestamp": [],
            "source": [],
            "payload_json": [],
            "event_date": [],
            "event_hour": [],
            "processed_at": [],
            "ingestion_status": [],
        }
        for event in events:
            rows["event_id"].append(event.event_id)
            rows["event_type"].append(event.event_type)
            rows["timestamp"].append(event.timestamp)
            rows["source"].append(event.source)
            rows["payload_json"].append(event.payload_json)
            rows["event_date"].append(event.event_date)
            rows["event_hour"].append(event.event_hour)
            rows["processed_at"].append(event.processed_at)
            rows["ingestion_status"].append(event.ingestion_status)

        return pa.table(rows, schema=DELTA_SCHEMA)

    def _maybe_optimize(self) -> None:
        """Run Delta table optimization if enough time has passed."""
        now = datetime.utcnow()
        if self._last_optimize is None:
            self._last_optimize = now
            return

        elapsed = (now - self._last_optimize).total_seconds()
        if elapsed >= self._config.optimize_interval_seconds:
            try:
                dt = DeltaTable(self._table_path)
                dt.optimize.compact()
                dt.vacuum(retention_hours=168, enforce_retention_duration=False)
                self._last_optimize = now
                logger.info("delta_table_optimized", path=self._table_path)
            except Exception:
                logger.exception("delta_optimize_failed")
