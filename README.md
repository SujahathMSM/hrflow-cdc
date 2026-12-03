# HRFlow CDC

[![CI](https://github.com/SujahathMSM/hrflow-cdc/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SujahathMSM/hrflow-cdc/actions/workflows/ci.yml)

An event-driven HR analytics pipeline built with MySQL, Debezium, Kafka, async Python, and PostgreSQL. It captures hires, transfers, salary-band changes, leave requests, and attendance from a synthetic HR system. The warehouse preserves employee history, and an optional AI layer classifies leave requests and answers reporting questions.

## Architecture

```mermaid
flowchart TD
    Seed["Python HR seed generator"] --> MySQL["MySQL 8.4"]
    MySQL -->|"Initial snapshot and row-based binlog"| Connect["Debezium in Kafka Connect"]
    Connect --> Kafka["Kafka 4.0 in KRaft mode"]
    Kafka --> UI["Kafka UI"]
    Kafka --> RawWorker["Async Python raw consumer"]
    RawWorker -->|"Invalid records"| DLQ["Kafka · hrflow.raw.dlq"]
    RawWorker -->|"Validated events and tombstones"| Raw["PostgreSQL · raw.cdc_events"]
    Raw --> Staging["PostgreSQL · typed staging views"]
    Staging --> Marts["PostgreSQL · employee history, leave and attendance"]
    Kafka -->|"New leave requests"| Classifier["Optional leave classifier"]
    Classifier --> Classified["PostgreSQL · ai.leave_classifications"]
    Marts --> API["Optional FastAPI · read-only reporting"]
    Classifier -.-> Meta["Meta Model API"]
    API -.-> Meta
```

The four CDC topics are `hrflow.hr.employees`, `hrflow.hr.departments`, `hrflow.hr.leave_requests`, and `hrflow.hr.attendance`. The raw worker writes each Kafka record under its **topic, partition, and offset**. It commits the next offset after PostgreSQL accepts the record or Kafka acknowledges the dead-letter publish.

## Run the core pipeline

Requirements are Docker with Compose v2, Bash, Git, OpenSSL, and curl. On Windows, run the commands in WSL with Docker Desktop integration enabled.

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

bash infra/debezium/register-mysql.sh
```

The registration script creates the CDC login and starts MySQL, Kafka, Connect, and Kafka UI. Check that the connector and its task are both `RUNNING`:

```bash
connect_url="http://$(docker compose port connect 8083)"
curl -fsS "$connect_url/connectors/hrflow-mysql/status"
```

Create the DLQ, then start the seed, raw consumer, and warehouse refresh:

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

Open [Kafka UI](http://localhost:8080), select **hrflow → Topics → hrflow.hr.employees → Messages**, then refresh the list. An insert has `op: "c"`, a transfer has `op: "u"`, and a delete has `op: "d"`. A delete can be followed by a keyed null-valued tombstone. Initial snapshot rows have `op: "r"`.

## Warehouse and query plans

This is **ELT**. The consumer loads Debezium events into PostgreSQL first. SQL extracts typed fields in staging, then builds the marts. The refresh checks for new raw records every ten seconds and rebuilds the facts transactionally when the raw count changes.

| Mart | Grain and behavior |
| --- | --- |
| `marts.dim_employee` | One row per employee version. Transfers and salary-band changes close one version and open another using SCD Type 2. |
| `marts.dim_department` | One row per department with its latest observed name. |
| `marts.fact_leave` | One row per leave request. Calendar days include both the start and end date. |
| `marts.fact_attendance` | One row per attendance record. Range partitions group records by month. |

A live fact links to the employee version valid at its source timestamp. A snapshot fact links to the employee version observed in that snapshot. The snapshot provides a baseline for facts that predate CDC.

Run the reproducible attendance benchmark:

```bash
docker compose exec -T postgres sh -c \
  'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < infra/postgres/004_explain_attendance.sql
```

The script uses 120,000 temporary fixture rows and rolls back afterward. Both plans prune January. In one local run, the February sequential scan discarded **56,935 rows**. The bitmap index scan found the same **12 matches**, with execution time changing from **2.842 ms to 0.075 ms** in that run.

## Demo: crash the raw consumer and recover

Let the seed run until it has created at least one leave request, then pause it. Keep the optional AI classifier stopped during this demo. Use these helpers in the same shell:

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

Wait until all four partitions show zero lag. Temporarily disable the raw worker’s restart policy so it stays down after the forced exit:

```bash
raw_id="$(docker compose ps -q raw-consumer)"
docker update --restart=no "$raw_id" &&
  docker compose kill -s SIGKILL raw-consumer

leave_id="$(create_demo_leave)"
printf 'New leave request: %s\n' "$leave_id"
raw_leave_count "$leave_id"
raw_lag
```

Expect **0** raw rows for that ID and, after Debezium publishes the insert, **1** pending record on the leave topic. Now recreate the worker from Compose, which restores its configured restart policy and reuses the same Kafka group:

```bash
docker compose up -d --force-recreate --no-deps --wait raw-consumer
raw_lag
raw_leave_count "$leave_id"
```

Once Kafka lag is back to **0**, expect **1** raw row for the new request. This demonstrates outage catch-up. Replay is covered separately by the integration test, which delivers the same Kafka record twice and checks that PostgreSQL keeps one row.

## Optional AI demo

The core pipeline and tests run without a model key. To enable the hosted demo, set `LLM_API_KEY` in the local `.env` and keep using synthetic data. The defaults are Meta Model API and `muse-spark-1.3`. Hosted calls are billed by Meta.

```bash
sed -i "s/^AI_READER_PASSWORD=$/AI_READER_PASSWORD=$(openssl rand -hex 24)/" .env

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

Swagger UI is at [localhost:8001/docs](http://localhost:8001/docs) with the default port. `/ask` sends the question and reporting schema to Meta. The app parses the returned SQL, allows one `SELECT` against one of two approved views, and runs it locally with a read-only PostgreSQL role and a row limit.

To try classification, define `create_demo_leave` from the recovery section and leave the seed paused:

```bash
dc_ai --profile ai-worker up -d --wait ai-leave
dc_ai --profile ai-worker logs -f --tail=20 ai-leave
```

Wait for `Ready for new leave requests`, then press **Ctrl+C** to exit the log view. Run `create_demo_leave` once. Watch the logs for `category=family`, then query the saved result and stop the worker:

```bash
dc_ai --profile ai-worker logs --tail=20 ai-leave

docker compose exec -T postgres sh -c \
  'exec psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT leave_request_id, category, summary, model FROM ai.leave_classifications ORDER BY classified_at DESC LIMIT 1;"'

dc_ai --profile ai-worker stop ai-leave
```

The classifier sends the fictional leave reason to Meta. PostgreSQL stores the classification. Warehouse query execution and result rows stay local.

## Tests

With Python 3.12 available and Docker running:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt

python -m ruff check seed raw_consumer ai_service tests
python -m pytest -q -m "not integration"
python -m pytest -q -m integration
```

If your distro ships a newer Python, use `uv venv --python 3.12 --seed .venv` to create the matching environment, then activate it and run the remaining commands.

GitHub Actions runs the same checks: 15 unit tests and one PostgreSQL integration test. The API tests use mocked model replies and the integration test starts a temporary PostgreSQL container.