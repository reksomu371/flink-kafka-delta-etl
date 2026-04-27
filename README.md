# Flink-Kafka-Delta ETL Ingestion Pipeline

A production-ready ETL ingestion pipeline that consumes events from Apache Kafka, processes them with Apache Flink, and writes the results to Delta Lake storage.

## Architecture

```
┌──────────┐     ┌──────────────────┐     ┌──────────────┐
│  Kafka   │────▶│  Apache Flink    │────▶│  Delta Lake  │
│  Topic   │     │  (Stream Proc.)  │     │  (Storage)   │
└──────────┘     └──────────────────┘     └──────────────┘
                        │
                  ┌─────┴──────┐
                  │ Parse JSON │
                  │ Validate   │
                  │ Transform  │
                  │ Enrich     │
                  └────────────┘
```

### Components

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Source | Apache Kafka | Event ingestion via topics |
| Processing | Apache Flink (PyFlink) | Stream processing, transformation, validation |
| Storage | Delta Lake | ACID-compliant columnar storage with partitioning |
| Schema | Pydantic + PyArrow | Data validation and type enforcement |
| Config | YAML + env vars | Flexible configuration management |

## Quick Start

### Prerequisites

- Python 3.9–3.11
- Java 11 (required by PyFlink)
- Docker & Docker Compose (for local Kafka)

### Installation

```bash
# Clone the repository
git clone https://github.com/reksomu371/flink-kafka-delta-etl.git
cd flink-kafka-delta-etl

# Create virtual environment
python -m venv .venv
source .venv/bin/activate

# Install with dev dependencies
pip install -e ".[dev]"
```

### Start Local Kafka

```bash
docker-compose up -d
```

This starts Zookeeper, Kafka broker, and creates the `etl-ingest-events` topic.

### Run the Pipeline

```bash
# Validate configuration (dry run)
etl-ingest --dry-run

# Start the pipeline
etl-ingest

# Or with a custom config
etl-ingest --config /path/to/settings.yaml
```

## Configuration

Configuration is loaded from `config/settings.yaml` with environment variable overrides.

### YAML Configuration

```yaml
kafka:
  bootstrap_servers: "localhost:9092"
  topic: "etl-ingest-events"
  group_id: "flink-etl-consumer-group"
  auto_offset_reset: "earliest"

flink:
  parallelism: 1
  checkpoint_interval_ms: 60000
  checkpoint_dir: "file:///tmp/flink-checkpoints"

delta:
  table_path: "./delta_output/events"
  partition_columns:
    - "event_date"
  write_mode: "append"
  batch_size: 1000
```

### Environment Variable Overrides

| Variable | Config Path | Example |
|----------|-----------|---------|
| `ETL_KAFKA_BOOTSTRAP_SERVERS` | `kafka.bootstrap_servers` | `broker:9092` |
| `ETL_KAFKA_TOPIC` | `kafka.topic` | `my-events` |
| `ETL_KAFKA_GROUP_ID` | `kafka.group_id` | `my-consumer` |
| `ETL_FLINK_PARALLELISM` | `flink.parallelism` | `4` |
| `ETL_DELTA_TABLE_PATH` | `delta.table_path` | `/data/delta/events` |
| `ETL_DELTA_BATCH_SIZE` | `delta.batch_size` | `5000` |
| `ETL_LOG_LEVEL` | `logging.level` | `DEBUG` |
| `ETL_CONFIG_PATH` | Config file path | `/etc/etl/settings.yaml` |

## Event Schema

### Input (Kafka Message)

```json
{
  "event_id": "evt-001",
  "event_type": "user_login",
  "timestamp": "2024-01-15T10:30:00Z",
  "source": "auth-service",
  "payload": {
    "user_id": "u-123",
    "ip": "10.0.0.1"
  },
  "metadata": {
    "region": "us-west-2"
  }
}
```

### Output (Delta Lake)

| Column | Type | Description |
|--------|------|-------------|
| `event_id` | string | Unique event identifier |
| `event_type` | string | Normalized event type |
| `timestamp` | timestamp | Original event timestamp |
| `source` | string | Source system |
| `payload_json` | string | JSON-serialized payload |
| `event_date` | string | Partition key (YYYY-MM-DD) |
| `event_hour` | int32 | Hour of event (0–23) |
| `processed_at` | timestamp | When the event was processed |
| `ingestion_status` | string | Processing status |

## Development

### Run Tests

```bash
# All tests
make test

# With coverage report
make test-cov

# Run specific test file
pytest tests/test_transformations.py -v
```

### Linting & Type Checking

```bash
make lint        # ruff linter
make typecheck   # mypy type checker
make format      # auto-format code
```

### Project Structure

```
flink-kafka-delta-etl/
├── src/etl/
│   ├── __init__.py
│   ├── config.py            # Configuration management
│   ├── schemas.py           # Pydantic models & PyArrow schema
│   ├── transformations.py   # Data transformation logic
│   ├── kafka_source.py      # Kafka source connector setup
│   ├── delta_sink.py        # Delta Lake writer
│   ├── flink_pipeline.py    # Flink pipeline orchestration
│   └── main.py              # CLI entry point
├── tests/
│   ├── conftest.py           # Shared fixtures
│   ├── test_config.py        # Config tests
│   ├── test_schemas.py       # Schema validation tests
│   ├── test_transformations.py # Transform logic tests
│   ├── test_kafka_source.py  # Kafka source tests (mocked)
│   ├── test_delta_sink.py    # Delta sink tests
│   ├── test_flink_pipeline.py # Pipeline component tests
│   ├── test_integration.py   # End-to-end integration tests
│   └── test_main.py          # Entry point tests
├── config/
│   └── settings.yaml         # Default configuration
├── docs/
│   └── architecture.md       # Detailed architecture docs
├── docker-compose.yml        # Local Kafka setup
├── pyproject.toml            # Project metadata & dependencies
├── Makefile                  # Development commands
└── .github/workflows/ci.yml  # CI pipeline
```

## Production Deployment

### Scaling

- Increase `flink.parallelism` to match Kafka partition count
- Adjust `delta.batch_size` based on throughput requirements
- Use S3/GCS/ADLS paths for `delta.table_path` in cloud deployments

### Monitoring

The pipeline uses `structlog` for structured JSON logging. Key log events:

- `kafka_source_built` — Kafka consumer initialized
- `delta_batch_written` — Batch written to Delta Lake
- `pipeline_failed` — Unrecoverable pipeline error
- `batch_transform_complete` — Batch processing summary

### Checkpointing

Flink checkpointing is enabled for fault tolerance. Configure:
- `checkpoint_interval_ms` — How often to checkpoint
- `checkpoint_dir` — Storage path (use cloud storage in production)

## License

MIT License
