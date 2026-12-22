# Real-Time Data Streaming and Lakehouse Platform

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![Apache Kafka](https://img.shields.io/badge/Kafka-3.5+-231F20.svg)](https://kafka.apache.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.4+-E25A1C.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.0-00ADD8.svg)](https://delta.io/)
[![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621.svg)](https://databricks.com/)

> **Portfolio reference architecture and code examples** illustrating Kafka/CDC event ingestion, PySpark Structured Streaming, Delta Lake medallion layers, data contracts, and orchestration patterns. The included offline validation helpers and synthetic tests do not establish a deployed high-throughput production system.

---

## 🏗️ Architecture & Data Ingestion Flow

```mermaid
flowchart LR
    subgraph Sources["Operational Sources"]
        CDC["CDC Event Streams<br/>(Transactional WAL)"]
        APIs["Microservice APIs"]
    end

    subgraph Kafka["Event Bus"]
        CDC --> KT["Kafka Topic: operational_events"]
        APIs --> KT
    end

    subgraph Spark["PySpark Streaming Engine"]
        KT --> SSS["Structured Streaming Ingestion"]
        SSS --> DQ["Data Quality & Contract Validator"]
        DQ --> Bronze[("Bronze: Delta Lake Raw")]
        Bronze --> Silver[("Silver: Cleaned & Deduplicated")]
        Silver --> Gold[("Gold: Curated Aggregates")]
    end

    subgraph Serving["Downstream Consumers"]
        Gold --> BI["Real-Time Dashboards"]
        Gold --> AI["AI/ML Feature Pipelines"]
    end
```

---

## 🚀 Key Technical Features

* **CDC Pattern Ingestion**: Seamlessly consumes write-ahead change logs from operational databases into Kafka topics.
* **Medallion Lakehouse Architecture**: Bronze (raw append-only), Silver (schema enforcement & deduplicated records), and Gold (pre-computed dimensional aggregations).
* **Fault-Tolerant Checkpointing**: End-to-end exactly-once processing semantics backed by Delta Lake transaction logs.
* **Automated Data Quality Validation**: In-stream schema drift detection, null constraint validation, and quarantine routing.
* **Databricks Workflows & Airflow Orchestration Design**: Illustrative maintenance scheduling patterns; no sub-second production performance benchmark is provided.

---

## 📂 Project Structure

```
realtime-lakehouse-streaming-platform/
├── .github/workflows/
│   └── ci.yml                 # GitHub Actions regression workflow
├── dags/
│   └── lakehouse_maintenance_dag.py # Airflow Delta compaction DAG
├── docs/
│   └── architecture.md        # Technical architectural specification
├── sample_data/
│   └── events.json            # Mock operational events
├── src/
│   ├── __init__.py
│   ├── cdc_producer.py        # Mock CDC transactional producer
│   ├── data_quality.py        # In-stream data contract validator
│   ├── schema.py              # Event StructType schema definitions
│   └── streaming_pipeline.py  # PySpark Structured Streaming engine
├── tests/
│   └── test_streaming.py      # Unit tests
├── docker-compose.yml         # Local Kafka & Zookeeper environment
├── requirements.txt           # Dependencies
└── .gitignore
```

---

## ⚡ Quickstart

```bash
git clone https://github.com/devmasonmir/realtime-lakehouse-streaming-platform.git
cd realtime-lakehouse-streaming-platform
python -m venv venv
.\venv\Scripts\activate
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

GitHub Actions runs the dependency-free compilation and regression suite on
Python 3.10 and 3.12 with read-only repository content permissions.

---

## Local batch validation

The synthetic `generate_cdc_event` helper accepts INSERT, UPDATE, and DELETE
operations. It trims and uppercases operation input, rejects unsupported values,
and sets `is_deleted` only for normalized DELETE events. Entity IDs must be
non-empty strings and are trimmed before being written to `payload.order_id`.
This prevents example producers from emitting unknown CDC operations or unusable
order keys.

`process_event_batch` accepts a list of decoded JSON values and returns
`(valid_events, quarantined)`. Each quarantine entry is `(original_value, errors)`.
Non-list batch containers raise `TypeError` before records are processed, preventing
mappings, tuples, and strings from being mistaken for event arrays.
Non-object records (including `null`, arrays, strings, numbers, and booleans) are
quarantined with `Event must be a JSON object`, so later valid records still run.
The helper preserves input records and their order within each output group.
The first valid occurrence of an `event_id` is accepted; later valid records
with the same ID in that batch are quarantined as duplicates. Surrounding
whitespace is ignored for duplicate comparison without modifying the original
events. An invalid record does not reserve its ID, so a later valid record can
still be accepted.
Object checks require non-null required fields and a JSON object payload.
`event_id`, `event_type`, and `source_system` must be non-blank strings.
`timestamp_ms` must be a non-negative signed 64-bit integer (not a boolean,
float, numeric string, or an integer above `2^63 - 1`), matching downstream
lakehouse integer storage. Optional `is_deleted` must be a boolean when present.
When `payload.op` is present, it must be the canonical `INSERT`, `UPDATE`, or
`DELETE` value. DELETE events must set `is_deleted` to `true`, while INSERT and
UPDATE events must omit the flag or set it to `false`; contradictory records are
quarantined before downstream lakehouse processing.
Extra fields are preserved; payload contents and event type names are not
restricted. This helper does not write quarantine records to storage.

### Offline command-line demo

From the repository root, validate the supplied synthetic sample with Python
3.10+ and the standard library only (no dependency installation required):

```bash
python -m src.validate_events sample_data/events.json
```

The command reads a UTF-8 JSON array and prints a JSON report with `valid_events`
and `quarantined` arrays to stdout. Each quarantine entry contains the original
`event` and its `errors`. Logs and input errors go to stderr, so stdout can be
redirected to a report file. Input files are never modified. Exit codes are `0`
for an entirely valid batch (including an empty array), `1` when any records are
quarantined, and `2` for unreadable files, malformed JSON, non-array input, or
duplicate object keys, non-finite JSON constants (`NaN`/`Infinity`), or
floating-point overflow. Invalid input produces no report.
Use synthetic data: the report includes the original record contents. This is
an offline contract-validation demo, not a Kafka/Spark or Delta Lake integration
test; it loads the whole array into memory. Duplicate detection is limited to
one call and does not maintain state across files or streaming micro-batches.

Run the batch-isolation and contract regression tests without Kafka, Spark, or
extra packages:

```bash
python -m unittest discover -s tests -p test_batch_validation.py -v
python -m unittest discover -s tests -p test_event_contract.py -v
python -m unittest discover -s tests -p test_validation_cli.py -v
```

## Scope and licensing

Independent portfolio reference implementation using synthetic inputs. Architecture diagrams may show components beyond the locally executed tests. No license file is currently included.
