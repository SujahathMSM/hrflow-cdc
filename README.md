# HRFlow CDC

**Real-time change data capture for HR data: MySQL → Debezium → Kafka → async Python → PostgreSQL warehouse, with an optional LLM layer.**

[![CI](https://github.com/SujahathMSM/hrflow-cdc/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SujahathMSM/hrflow-cdc/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-4.0%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Debezium](https://img.shields.io/badge/Debezium-3.2-91D443)
![MySQL](https://img.shields.io/badge/MySQL-8.4-4479A1?logo=mysql&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688?logo=fastapi&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose%20v2-2496ED?logo=docker&logoColor=white)

HRFlow CDC streams every change in an HR system's operational database into an analytics warehouse as it happens. A synthetic HR app writes hires, transfers, salary-band changes, leave requests and attendance to MySQL. Debezium reads the binlog and publishes each row change to Kafka. An async Python consumer lands the events in PostgreSQL, and SQL models turn them into a star schema that keeps the full employee history.

An optional AI service classifies new leave requests and answers reporting questions in plain English. It does this through tightly guarded, read-only text-to-SQL.

---

## Contents

- [Highlights](#highlights)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Delivery guarantees](#delivery-guarantees)
- [Data model](#data-model)
- [Quick start](#quick-start)
- [Inspecting CDC events](#inspecting-cdc-events)
- [Warehouse performance](#warehouse-performance)
- [Failure recovery demo](#failure-recovery-demo)
- [AI layer (optional)](#ai-layer-optional)
- [Testing and CI](#testing-and-ci)
- [Configuration](#configuration)
- [Project structure](#project-structure)
- [Design decisions](#design-decisions)
- [Limitations and next steps](#limitations-and-next-steps)

---

## Highlights

| Area | What it shows |
| --- | --- |
| **Change data capture** | Debezium MySQL connector with an initial snapshot followed by row-based binlog streaming. Inserts, updates, deletes and tombstones are all handled. |
| **Event-driven ingestion** | An async `aiokafka` consumer with manual offset commits and Pydantic validation of the Debezium envelope. |
| **Idempotent writes** | Every record is keyed on `(topic, partition, offset)` and inserted with `ON CONFLICT DO NOTHING`, so a redelivered message never creates a duplicate row. |
| **Dead-letter queue** | Records that fail validation or that PostgreSQL rejects go to `hrflow.raw.dlq` with the original bytes and the reason, and the pipeline keeps flowing. |
| **ELT warehouse** | Raw → staging → marts in PostgreSQL, with SCD Type 2 employee history and a month-partitioned attendance fact. |
| **Query optimisation** | A reproducible `EXPLAIN (ANALYZE, BUFFERS)` benchmark showing partition pruning plus a composite index. |
| **AI with guardrails** | LLM leave classification, and a `/ask` endpoint whose generated SQL is parsed into an AST, checked against an allowlist and run under a read-only role. |
| **Engineering hygiene** | Fully Dockerised with healthchecks, secrets generated into `.env`, Ruff, pytest (unit + PostgreSQL integration) and GitHub Actions CI. |

---

## Architecture

```mermaid
flowchart LR
    subgraph Source["Source system"]
        Seed["HR seed generator<br/>(Python)"] --> MySQL[("MySQL 8.4<br/>ROW binlog")]
    end

    subgraph Streaming["Streaming layer"]
        Connect["Debezium<br/>Kafka Connect"]
        Kafka[["Kafka 4.0<br/>KRaft"]]
        DLQ[["hrflow.raw.dlq"]]
        UI["Kafka UI"]
    end

    subgraph Warehouse["PostgreSQL 17 warehouse"]
        Raw[("raw.cdc_events")]
        Staging["staging views"]
        Marts[("marts<br/>star schema")]
    end

    subgraph AI["Optional AI service"]
        Classifier["Leave classifier"]
        API["FastAPI<br/>/health · /pipeline/stats · /ask"]
        LLM(["LLM API"])
    end

    MySQL -- "snapshot + binlog" --> Connect --> Kafka
    Kafka --> UI
    Kafka --> Consumer["Async raw consumer<br/>(aiokafka)"]
    Consumer -- "valid events + tombstones" --> Raw
    Consumer -- "invalid records" --> DLQ
    Raw --> Staging --> Marts
    Kafka -- "new leave requests" --> Classifier --> AIResults[("ai.leave_classifications")]
    Marts --> API
    Classifier -.-> LLM
    API -.-> LLM
```

**How a change moves through the system**

1. The seed generator keeps writing realistic HR activity to MySQL every few seconds.
2. Debezium reads the binlog and publishes one JSON event per row change to a topic per table: `hrflow.hr.employees`, `hrflow.hr.departments`, `hrflow.hr.leave_requests` and `hrflow.hr.attendance`.
3. The raw consumer validates each event and stores it in `raw.cdc_events` under its Kafka coordinates. Only after the write succeeds does it commit the next offset.
4. A refresh loop checks for new raw events every 10 seconds and rebuilds the staging views and marts in a transaction.
5. The optional AI service reads from Kafka (classifier) and from approved reporting views (API).

---

## Tech stack

| Layer | Technology |
| --- | --- |
| Source database | MySQL 8.4.9 (InnoDB, `binlog_format=ROW`, `binlog_row_image=FULL`) |
| CDC | Debezium 3.2.4 MySQL connector on Kafka Connect |
| Message broker | Apache Kafka 4.0.0 in KRaft mode (no ZooKeeper), Kafka UI (kafbat) |
| Ingestion | Python 3.12, `asyncio`, `aiokafka`, `asyncpg`, Pydantic v2 |
| Warehouse | PostgreSQL 17.9, SQL ELT models, range partitioning |
| API and AI | FastAPI, `httpx`, `pglast` (PostgreSQL parser) for SQL validation, OpenAI-compatible chat endpoint with JSON-schema output |
| Tooling | Docker Compose v2, Bash, Ruff, pytest, GitHub Actions |

---

## Delivery guarantees

The pipeline gives **at-least-once delivery from Kafka with an idempotent sink**, so the warehouse effectively sees each change exactly once.

| Concern | How it is handled |
| --- | --- |
| Crash before the write | The offset is not committed, so Kafka redelivers the record when the consumer restarts. |
| Crash after the write but before the commit | The record is redelivered, and the primary key `(topic, partition_id, kafka_offset)` with `ON CONFLICT DO NOTHING` drops the duplicate. The log line records it as `duplicate`. |
| Malformed or unexpected events | Pydantic rejects the record and it is published to `hrflow.raw.dlq` with the source address, the reason, and the base64-encoded key and value. The offset is committed only after Kafka acknowledges the DLQ write. |
| Database-level rejections | `asyncpg.DataError` is routed to the DLQ the same way, so one bad row cannot block a partition. |
| Deletes | Debezium `op: "d"` events are stored, and the keyed null-value tombstones that follow are stored as `operation = 'tombstone'`. |
| DLQ producer | `enable_idempotence=True` avoids duplicate dead letters on producer retries. |
| Graceful shutdown | SIGINT and SIGTERM stop the poll loop cleanly before the connection closes. |

---

## Data model

### Source (MySQL `hr`)

`departments`, `employees`, `leave_requests` and `attendance`, with foreign keys, check constraints (valid date ranges, 0–1440 minutes worked) and a unique `(employee_id, work_date)` on attendance.

### Warehouse layers (PostgreSQL)

| Layer | Objects | Purpose |
| --- | --- | --- |
| **Raw** | `raw.cdc_events` | Append-only copy of every Debezium event, keyed by Kafka coordinates. A check constraint enforces a valid shape per operation. |
| **Staging** | `staging.hr_changes`, `staging.latest_rows`, `staging.employee_versions`, … | Typed views that unpack `before` and `after` row images and remove updates that changed only timestamps. |
| **Marts** | see below | Star schema for reporting. |

| Mart | Grain and behaviour |
| --- | --- |
| `marts.dim_employee` | One row per employee **version** (SCD Type 2). A transfer or salary-band change closes the current version (`valid_to`) and opens a new one. A unique partial index guarantees one current version per employee. |
| `marts.dim_department` | One row per department with its latest name. |
| `marts.fact_leave` | One row per leave request. Calendar days include both the start and end date. |
| `marts.fact_attendance` | One row per attendance record, **range-partitioned by month** on `work_date`, with an `(employee_id, work_date)` index. |

Live facts join to the employee version that was valid at the source timestamp. Facts from the initial snapshot join to the version seen in that snapshot, which gives a baseline for history that predates CDC.

---

## Quick start

### Prerequisites

Docker with Compose v2, Bash, Git, OpenSSL and curl. On Windows, run the commands in **WSL** with Docker Desktop's WSL integration enabled.

### 1. Clone and create secrets

```bash
git clone https://github.com/SujahathMSM/hrflow-cdc.git
cd hrflow-cdc

if [ ! -e .env ]; then
  (
    umask 077
    cp .env.example .env
  )
fi

for name in MYSQL_PASSWORD MYSQL_ROOT_PASSWORD POSTGRES_PASSWORD; do
  if grep -qx "${name}=" .env; then
    value=$(openssl rand -hex 24)
    sed -i "s/^${name}=$/${name}=${value}/" .env
  fi
done
```

### 2. Start the streaming stack and register Debezium

```bash
bash infra/debezium/register-mysql.sh
```

The script creates the dedicated CDC login, then starts MySQL, Kafka, Kafka Connect and Kafka UI, and registers the connector. Confirm that the connector and its task both report `RUNNING`:

```bash
connect_url="http://$(docker compose port connect 8083)"
curl -fsS "$connect_url/connectors/hrflow-mysql/status"
```

### 3. Create the DLQ and start the pipeline

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create --if-not-exists \
  --topic hrflow.raw.dlq \
  --partitions 1 --replication-factor 1 \
  --config max.message.bytes=3000000

docker compose up -d --build --wait seed raw-consumer warehouse-elt
docker compose logs --tail=20 raw-consumer warehouse-elt
```

### Services and ports

| Service | Purpose | Local address |
| --- | --- | --- |
| `kafka-ui` | Browse topics, messages and consumer groups | http://localhost:8080 |
| `connect` | Kafka Connect REST API (Debezium) | http://localhost:8083 |
| `api` *(optional)* | FastAPI reporting service, Swagger at `/docs` | http://localhost:8001 |

All ports bind to `127.0.0.1` only.

---

## Inspecting CDC events

Open **Kafka UI → hrflow → Topics → `hrflow.hr.employees` → Messages** and refresh the list.

| `op` | Meaning |
| --- | --- |
| `r` | Row read during the initial snapshot |
| `c` | Insert (for example, a new hire) |
| `u` | Update (for example, a transfer or salary-band change), with `before` and `after` images |
| `d` | Delete, usually followed by a keyed tombstone with a null value |

---

## Warehouse performance

The attendance benchmark loads 120,000 temporary fixture rows into a month-partitioned table, compares the query plan before and after adding a composite index, then rolls everything back:

```bash
docker compose exec -T postgres sh -c \
  'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < infra/postgres/004_explain_attendance.sql
```

Query: total minutes worked by one employee in February.

| | Without index | With `(employee_id, work_date)` index |
| --- | --- | --- |
| Partition pruning | January pruned | January pruned |
| Access path | Sequential scan of the February partition | Bitmap index scan |
| Rows discarded by filter | 56,935 | — |
| Matching rows | 12 | 12 |
| Execution time (one local run) | **2.842 ms** | **0.075 ms** |

Timings vary by machine. The script is included so anyone can reproduce them.

---

## Failure recovery demo

This demo kills the consumer with `SIGKILL`, creates a change while it is down, then shows that nothing is lost on restart.

Let the seed create at least one leave request, then pause it. Keep the optional AI classifier stopped. Define these helpers in the same shell:

```bash
docker compose stop seed

raw_lag() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka:9092 --describe --group hrflow-raw-v1
}

create_demo_leave() {
  docker compose exec -T mysql sh -c \
    'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --protocol=TCP -h 127.0.0.1 -u "$MYSQL_USER" -N "$MYSQL_DATABASE"' <<'SQL'
INSERT INTO leave_requests (employee_id, start_date, end_date, reason)
SELECT employee_id, CURRENT_DATE + INTERVAL 7 DAY,
       CURRENT_DATE + INTERVAL 8 DAY, 'Taking two days off for a family event.'
FROM leave_requests
ORDER BY id DESC
LIMIT 1;

SELECT LAST_INSERT_ID();
SQL
}

raw_leave_count() {
  docker compose exec -T postgres sh -c \
    'exec psql -XAt -v ON_ERROR_STOP=1 -v leave_id="$1" -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
    sh "$1" <<'SQL'
SELECT count(*) FROM raw.cdc_events
WHERE source_table = 'leave_requests'
  AND operation = 'c'
  AND message_key->>'id' = :'leave_id';
SQL
}

raw_lag
```

**1. Kill the consumer.** Wait until all four partitions show zero lag. Then disable the restart policy temporarily so the worker stays down:

```bash
raw_id="$(docker compose ps -q raw-consumer)"
docker update --restart=no "$raw_id" &&
  docker compose kill -s SIGKILL raw-consumer

leave_id="$(create_demo_leave)"
printf 'New leave request: %s\n' "$leave_id"
raw_leave_count "$leave_id"
raw_lag
```

Expected: **0** raw rows for the new ID and **1** pending record on the leave topic.

**2. Restart it.** Recreating the worker restores its restart policy and rejoins the same consumer group:

```bash
docker compose up -d --force-recreate --no-deps --wait raw-consumer
raw_lag
raw_leave_count "$leave_id"
```

Expected: lag returns to **0** and the new request has exactly **1** raw row.

This shows outage catch-up. Duplicate delivery is covered separately by the integration test, which sends the same Kafka record twice and checks that PostgreSQL keeps one row.

---

## AI layer (optional)

The core pipeline and the test suite run without any model key. The AI service talks to an OpenAI-compatible chat endpoint configured with `LLM_BASE_URL`, `LLM_MODEL` and `LLM_API_KEY`. The defaults point to the Meta Model API with `muse-spark-1.3`, and hosted calls are billed by the provider. Use synthetic data only.

### API

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/health` | Checks PostgreSQL connectivity |
| `GET` | `/pipeline/stats` | Pipeline counters from `reporting.pipeline_stats` |
| `POST` | `/ask` | Plain-English question → validated SQL → results |

### Text-to-SQL safety controls

`/ask` never runs model output directly. Every proposal has to pass all of these checks:

1. **Structured output.** The model must return JSON that matches a Pydantic schema, otherwise the request fails.
2. **AST validation.** The SQL is parsed with `pglast`, the real PostgreSQL parser, and must be exactly **one `SELECT`**.
3. **Source allowlist.** It may read only from one approved view, `reporting.leave_requests` or `reporting.attendance`. Raw, staging and mart tables are unreachable.
4. **Node allowlist.** Only approved functions (`count`, `sum`, `avg`, `min`, `max`, `round`, `date_trunc`), operators and types are accepted. `SELECT INTO`, locking clauses, subqueries and multiple statements are rejected.
5. **Least privilege at runtime.** The query runs in a **read-only transaction** as the `hrflow_reader` role, which only has `SELECT` on the reporting views, and with a row limit.

Only the question and the reporting schema go to the model. Query execution and result rows stay local.

### Run the API

```bash
sed -i "s/^AI_READER_PASSWORD=$/AI_READER_PASSWORD=$(openssl rand -hex 24)/" .env
# Also set LLM_API_KEY in .env

dc_ai() {
  docker compose -f compose.yaml -f compose.override.yaml -f compose.ai.yaml "$@"
}

dc_ai up -d --build --wait api
api_url="http://$(dc_ai port api 8000)"

curl --retry 5 --retry-all-errors --retry-delay 1 -fsS "$api_url/health"
curl -fsS "$api_url/pipeline/stats"
curl -sS "$api_url/ask" -H 'Content-Type: application/json' \
  -d '{"question":"Show total calendar days requested per department, highest first."}'
```

Swagger UI: [localhost:8001/docs](http://localhost:8001/docs).

### Run the leave classifier

Define `create_demo_leave` from the [recovery demo](#failure-recovery-demo) and keep the seed paused:

```bash
dc_ai --profile ai-worker up -d --wait ai-leave
dc_ai --profile ai-worker logs -f --tail=20 ai-leave
```

Wait for `Ready for new leave requests`, press **Ctrl+C**, then run `create_demo_leave` once. The log shows a line such as `category=family`. Check the stored result and stop the worker:

```bash
docker compose exec -T postgres sh -c \
  'exec psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT leave_request_id, category, summary, model FROM ai.leave_classifications ORDER BY classified_at DESC LIMIT 1;"'

dc_ai --profile ai-worker stop ai-leave
```

---

## Testing and CI

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt

python -m ruff check seed raw_consumer ai_service tests
python -m pytest -q -m "not integration"   # unit tests
python -m pytest -q -m integration         # needs Docker
```

If your distro ships a newer Python, create the environment with `uv venv --python 3.12 --seed .venv`.

| Suite | What it covers |
| --- | --- |
| `tests/test_raw_consumer.py` | Debezium envelope validation for `r`, `c`, `u` and `d`. Tombstones are kept distinct from JSON `null`. A row that doesn't match its key is rejected. Invalid JSON is routed to the DLQ. |
| `tests/test_ai.py` | The SQL guard accepts reporting aggregates and rejects other schemas, multiple statements, DML and `SELECT INTO`. `/ask` is tested with mocked model replies (200 vs 422). |
| `tests/test_warehouse_integration.py` | A real PostgreSQL container: **replay idempotency** (the same Kafka record delivered twice gives one row) and correct SCD Type 2 employee history. |

GitHub Actions runs Ruff, **15 unit tests** and **1 PostgreSQL integration test** on every push and pull request to `main`. The workflow has read-only permissions and does not persist checkout credentials.

---

## Configuration

All settings live in `.env`, created from [`.env.example`](.env.example). Secrets are never committed.

| Variable | Default | Purpose |
| --- | --- | --- |
| `MYSQL_DATABASE`, `MYSQL_USER` | `hr`, `hr_app` | Source database and application user |
| `MYSQL_PASSWORD`, `MYSQL_ROOT_PASSWORD` | generated | MySQL credentials |
| `DEBEZIUM_MYSQL_PASSWORD` | generated by script | Dedicated CDC login, passed to Connect through an env config provider |
| `POSTGRES_DB`, `POSTGRES_USER` | `hr_warehouse`, `warehouse_admin` | Warehouse database and admin user |
| `POSTGRES_PASSWORD` | generated | Warehouse credentials |
| `CONNECT_PORT`, `KAFKA_UI_PORT` | `8083`, `8080` | Local ports |
| `SEED_INTERVAL_SECONDS` | `2` | How often the generator writes HR activity |
| `LLM_BASE_URL`, `LLM_MODEL` | Meta Model API, `muse-spark-1.3` | Optional AI provider |
| `LLM_API_KEY` | empty | Required only for the AI services |
| `AI_READER_PASSWORD` | empty | Password for the read-only `hrflow_reader` role |

---

## Project structure

```text
hrflow-cdc/
├── compose.yaml               # MySQL, PostgreSQL, Kafka (KRaft), Kafka Connect, Kafka UI, seed
├── compose.override.yaml      # Raw consumer, warehouse ELT loop, Connect secret provider
├── compose.ai.yaml            # Optional AI API and leave classifier
├── infra/
│   ├── mysql/                 # Source HR schema
│   ├── debezium/              # Connector config and registration script
│   └── postgres/              # Raw, warehouse, refresh, benchmark and AI SQL
├── seed/                      # Synthetic HR activity generator
├── raw_consumer/              # Async Kafka → PostgreSQL ingestion with DLQ
├── ai_service/                # FastAPI app, leave worker, model client, SQL guard
├── tests/                     # Unit and integration tests
└── .github/workflows/ci.yml   # Lint and test pipeline
```

---

## Design decisions

- **CDC rather than dual writes.** The HR app writes only to MySQL. Reading the binlog captures every change, including ones made outside the app, without adding coupling or a risk of the two stores disagreeing.
- **ELT over ETL.** The consumer stores events unchanged, and all business logic lives in SQL. Marts can be rebuilt from raw at any time, and a modelling bug never means re-reading Kafka.
- **Kafka coordinates as the natural key.** `(topic, partition, offset)` is unique and stable, so idempotency needs no extra state, locks or deduplication cache.
- **Commit after write.** Offsets are committed per record only after PostgreSQL or the DLQ acknowledges it. This trades some throughput for a simple and auditable guarantee.
- **SCD Type 2 for employees.** HR reporting needs answers as of a point in time ("which department was this person in when they took leave?"), not just the latest state.
- **Defence in depth for LLM SQL.** Parsing, allowlisting and database permissions each block unsafe queries on their own, so one failed layer is not enough to expose data.

---

## Limitations and next steps

This is a single-node portfolio deployment, not a production cluster.

- Kafka runs one broker with replication factor 1 and one partition per topic.
- The warehouse refresh rebuilds the facts transactionally when the raw count changes. Incremental (merge-based) models would scale better.
- Per-record commits favour clarity over throughput. Batched commits are the next optimisation.

Possible extensions: Avro or JSON Schema with a schema registry, consumer-lag metrics in Prometheus and Grafana, dbt for the ELT models, and a local LLM option for fully offline AI.

---

## Author

**Mohamed Sujahath**, Python backend and AI engineer
[GitHub](https://github.com/SujahathMSM) · [LinkedIn](https://www.linkedin.com/in/sujahath-siddeek)