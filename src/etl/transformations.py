"""Data transformation logic for the ETL pipeline."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import structlog

from etl.schemas import IngestEvent, ProcessedEvent

logger = structlog.get_logger(__name__)


def parse_raw_event(raw_json: str) -> IngestEvent | None:
    """Parse a raw JSON string into an IngestEvent.

    Args:
        raw_json: JSON string from Kafka message.

    Returns:
        Parsed IngestEvent or None if parsing fails.
    """
    try:
        data = json.loads(raw_json)
        return IngestEvent(**data)
    except (json.JSONDecodeError, ValueError) as exc:
        logger.warning("failed_to_parse_event", error=str(exc), raw=raw_json[:200])
        return None


def transform_event(event: IngestEvent) -> ProcessedEvent:
    """Transform an IngestEvent into a ProcessedEvent for storage.

    Enriches the event with derived fields like event_date and event_hour.

    Args:
        event: Validated ingest event.

    Returns:
        ProcessedEvent ready for Delta Lake.
    """
    return ProcessedEvent(
        event_id=event.event_id,
        event_type=event.event_type,
        timestamp=event.timestamp,
        source=event.source,
        payload_json=json.dumps(event.payload, default=str),
        event_date=event.timestamp.strftime("%Y-%m-%d"),
        event_hour=event.timestamp.hour,
        processed_at=datetime.utcnow(),
        ingestion_status="success",
    )


def enrich_payload(payload: dict[str, Any], source: str) -> dict[str, Any]:
    """Enrich event payload with additional metadata.

    Args:
        payload: Original event payload.
        source: Source system identifier.

    Returns:
        Enriched payload dictionary.
    """
    enriched = dict(payload)
    enriched["_enriched_at"] = datetime.utcnow().isoformat()
    enriched["_source_system"] = source
    return enriched


def filter_events(events: list[IngestEvent], event_types: list[str]) -> list[IngestEvent]:
    """Filter events by allowed event types.

    Args:
        events: List of ingest events.
        event_types: Allowed event type strings.

    Returns:
        Filtered list of events.
    """
    allowed = {t.lower() for t in event_types}
    return [e for e in events if e.event_type in allowed]


def batch_transform(raw_messages: list[str]) -> list[ProcessedEvent]:
    """Parse and transform a batch of raw Kafka messages.

    Args:
        raw_messages: List of raw JSON strings from Kafka.

    Returns:
        List of successfully processed events.
    """
    processed: list[ProcessedEvent] = []
    for raw in raw_messages:
        event = parse_raw_event(raw)
        if event is not None:
            processed.append(transform_event(event))
    logger.info(
        "batch_transform_complete",
        total=len(raw_messages),
        successful=len(processed),
        failed=len(raw_messages) - len(processed),
    )
    return processed
