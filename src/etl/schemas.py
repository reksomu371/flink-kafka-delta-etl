"""Data schemas and models for the ETL pipeline."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
from pydantic import BaseModel, Field, field_validator


class IngestEvent(BaseModel):
    """Schema for incoming Kafka events."""

    event_id: str = Field(..., description="Unique event identifier")
    event_type: str = Field(..., description="Type/category of the event")
    timestamp: datetime = Field(..., description="Event timestamp in ISO 8601")
    source: str = Field(..., description="Source system that produced the event")
    payload: dict[str, Any] = Field(default_factory=dict, description="Event payload data")
    metadata: dict[str, Any] | None = Field(default=None, description="Optional metadata")

    @field_validator("event_type")
    @classmethod
    def validate_event_type(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("event_type must not be empty")
        return v.strip().lower()

    @field_validator("source")
    @classmethod
    def validate_source(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("source must not be empty")
        return v.strip()


class ProcessedEvent(BaseModel):
    """Schema for processed events ready for Delta Lake storage."""

    event_id: str
    event_type: str
    timestamp: datetime
    source: str
    payload_json: str = Field(..., description="JSON-serialized payload")
    event_date: str = Field(..., description="Partition key: YYYY-MM-DD")
    event_hour: int = Field(..., description="Hour of the event (0-23)")
    processed_at: datetime = Field(
        default_factory=datetime.utcnow, description="Processing timestamp"
    )
    ingestion_status: str = Field(default="success", description="Processing status")


DELTA_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("timestamp", pa.timestamp("us"), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("payload_json", pa.string(), nullable=False),
        pa.field("event_date", pa.string(), nullable=False),
        pa.field("event_hour", pa.int32(), nullable=False),
        pa.field("processed_at", pa.timestamp("us"), nullable=False),
        pa.field("ingestion_status", pa.string(), nullable=False),
    ]
)
