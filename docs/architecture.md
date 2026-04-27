# Architecture Documentation

## System Overview

The Flink-Kafka-Delta ETL pipeline is a real-time data ingestion system that reads events from Apache Kafka, processes them through Apache Flink's stream processing engine, and persists the results in Delta Lake format for downstream analytics.

## Data Flow

```
                         ┌─────────────────────────────────────────────┐
                         │          Apache Flink Runtime               │
                         │                                             │
┌──────────┐             │  ┌───────────┐   ┌──────────────┐          │   ┌───────────────┐
│ Producers│──messages──▶│  │  Kafka    │──▶│  MapFunction │          │──▶│  Delta Lake   │
│ (apps,   │             │  │  Source   │   │  (Parse +    │          │   │  (Partitioned │
│  services│             │  │  Connector│   │   Transform) │          │   │   by date)    │
│  IoT)    │             │  └───────────┘   └──────┬───────┘          │   └───────────────┘
└──────────┘             │                         │                  │
                         │                  ┌──────▼───────┐          │
                         │                  │  Delta Sink  │          │
                         │                  │  Function    │          │
                         │                  │  (Batched)   │          │
                         │                  └──────────────┘          │
                         └─────────────────────────────────────────────┘
```

## Component Details

### 1. Kafka Source (`kafka_source.py`)

The Kafka source uses Flink's native `KafkaSource` connector with the following features:

- **Deserialization**: Messages are consumed as raw JSON strings using `SimpleStringSchema`
- **Offset Management**: Configurable offset strategy (earliest, latest, committed)
- **Consumer Groups**: Supports Kafka consumer groups for parallel consumption
- **Watermarks**: Currently uses `no_watermarks()` strategy; can be extended for event-time processing

**Key Configuration:**
- `bootstrap_servers`: Kafka broker addresses
- `topic`: Source topic name
- `group_id`: Consumer group for offset tracking
- `auto_offset_reset`: Where to start reading when no committed offset exists

### 2. Stream Processing (`flink_pipeline.py`)

The Flink pipeline consists of two main operators:

#### EventParseMapFunction
A `MapFunction` that:
1. Parses raw JSON strings into `IngestEvent` Pydantic models
2. Validates all required fields
3. Transforms to `ProcessedEvent` with derived fields
4. Returns serialized JSON for the sink

Invalid events are tagged with `_error: true` and skipped by the sink.

#### DeltaLakeSinkFunction
A `SinkFunction` that:
1. Buffers incoming processed events
2. Flushes to Delta Lake when `batch_size` is reached
3. Performs a final flush on `close()`
4. Periodically triggers Delta table optimization (compaction + vacuum)

### 3. Data Transformation (`transformations.py`)

Transformations applied to each event:

| Step | Description |
|------|-------------|
| Parse | JSON deserialization with error handling |
| Validate | Pydantic model validation (types, required fields) |
| Normalize | Event type lowercased and trimmed |
| Enrich | Add `event_date`, `event_hour`, `processed_at` |
| Serialize | Payload converted to JSON string for storage |

### 4. Delta Lake Sink (`delta_sink.py`)

The Delta sink manages writing to Delta Lake tables with:

- **Partitioning**: Events are partitioned by `event_date` for efficient querying
- **ACID Transactions**: Each batch write is atomic via Delta Lake's transaction log
- **Schema Enforcement**: PyArrow schema ensures type consistency
- **Optimization**: Periodic compaction and vacuum to manage small files

### 5. Schema Management (`schemas.py`)

Two-layer schema approach:

1. **Pydantic Models** — Runtime validation with type coercion
   - `IngestEvent`: Input validation with custom validators
   - `ProcessedEvent`: Output model with derived fields

2. **PyArrow Schema** — Storage-level type enforcement
   - `DELTA_SCHEMA`: Defines exact column types for Delta Lake

### 6. Configuration (`config.py`)

Hierarchical configuration with precedence:

```
Environment Variables (ETL_*) > YAML File > Defaults
```

All config classes are frozen dataclasses for immutability.

## Error Handling Strategy

| Error Type | Handling | Impact |
|-----------|---------|--------|
| Invalid JSON | Logged, event skipped | No data loss of valid events |
| Schema violation | Logged, event skipped | Malformed events filtered |
| Delta write failure | Exception raised, retry | Pipeline restarts from checkpoint |
| Kafka disconnect | Flink restart strategy | Auto-reconnect with backoff |

## Fault Tolerance

1. **Flink Checkpointing**: Periodic snapshots of operator state
2. **Kafka Offsets**: Committed after successful processing
3. **Delta Transactions**: Atomic writes prevent partial data
4. **Restart Strategy**: Configurable fixed-delay restart on failures

## Scalability Considerations

- **Horizontal**: Increase Flink parallelism and Kafka partitions
- **Batch Size**: Tune `delta.batch_size` for throughput vs. latency trade-off
- **Storage**: Use cloud object storage (S3, GCS, ADLS) for Delta tables in production
- **Compaction**: Periodic optimization prevents small-file problem

## Deployment Modes

### Local Development
- Docker Compose for Kafka/Zookeeper
- Local filesystem for Delta tables
- Single-node Flink execution

### Production
- Managed Kafka (Confluent Cloud, Amazon MSK)
- Flink cluster (standalone, YARN, or Kubernetes)
- Cloud storage for Delta Lake (S3, GCS, ADLS)
- Structured JSON logging for observability
