import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock

import asyncpg
import pytest
from aiokafka import ConsumerRecord
from testcontainers.postgres import PostgresContainer

from worker import store_or_dead_letter

SQL_DIR = Path(__file__).resolve().parents[1] / "infra" / "postgres"


def apply_sql(postgres, filename):
    sql = (SQL_DIR / filename).read_text(encoding="utf-8")
    run = postgres.get_wrapped_container().exec_run(
        [
            "sh", "-c",
            'printf "%s" "$1" | PGPASSWORD="$POSTGRES_PASSWORD" psql -Xq '
            '-v ON_ERROR_STOP=1 -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
            "apply-sql", sql,
        ]
    )
    assert run.exit_code == 0, run.output.decode()


def event(table, offset, operation, *, before=None, after=None):
    row = after if after is not None else before
    key = json.dumps({"id": row["id"]}).encode()
    value = json.dumps({
        "op": operation,
        "before": before,
        "after": after,
        "source": {
            "connector": "mysql",
            "name": "hrflow",
            "db": "hr",
            "table": table,
            "ts_ms": 1796204078000,
        },
    }).encode()
    return ConsumerRecord(
        topic=f"hrflow.hr.{table}", partition=0, offset=offset,
        timestamp=1796204078000, timestamp_type=0, key=key, value=value,
        checksum=None, serialized_key_size=len(key), serialized_value_size=len(value),
        headers=(),
    )


@pytest.mark.integration
def test_replay_and_employee_history_in_postgres():
    with PostgresContainer(
        "postgres:17.9", username="test_user", password="test_password", dbname="test_db",
        driver=None,
    ) as postgres:
        apply_sql(postgres, "001_raw.sql")
        apply_sql(postgres, "002_warehouse.sql")

        async def check():
            connection = await asyncpg.connect(postgres.get_connection_url())
            dlq = AsyncMock()
            try:
                for offset, name in enumerate(("Support", "Engineering")):
                    await store_or_dead_letter(
                        connection, dlq,
                        event("departments", offset, "r", after={"id": offset + 1, "name": name}),
                    )

                employee = {
                    "id": 134,
                    "department_id": 1,
                    "full_name": "Test Employee",
                    "email": "test@example.com",
                    "salary_band": "B2",
                    "hired_on": 20789,
                    "updated_at": "2026-12-02T09:34:36.081252Z",
                }
                hire = event("employees", 0, "c", after=employee)
                await store_or_dead_letter(connection, dlq, hire)
                await store_or_dead_letter(connection, dlq, hire)

                count = await connection.fetchval(
                    "SELECT count(*) FROM raw.cdc_events WHERE source_table = 'employees'"
                )
                assert count == 1

                apply_sql(postgres, "003_refresh_warehouse.sql")
                first_key = await connection.fetchval(
                    "SELECT employee_sk FROM marts.dim_employee WHERE employee_id = 134"
                )
                assert first_key is not None

                transfer = event(
                    "employees", 1, "u", before=employee,
                    after={
                        **employee,
                        "department_id": 2,
                        "updated_at": "2026-12-02T09:34:38.098265Z",
                    },
                )
                await store_or_dead_letter(connection, dlq, transfer)
                apply_sql(postgres, "003_refresh_warehouse.sql")
                apply_sql(postgres, "003_refresh_warehouse.sql")

                versions = await connection.fetch(
                    """SELECT employee_sk, department_id, valid_from, valid_to
                       FROM marts.dim_employee WHERE employee_id = 134
                       ORDER BY start_offset"""
                )
                assert [row["department_id"] for row in versions] == [1, 2]
                assert versions[0]["employee_sk"] == first_key
                assert versions[0]["valid_to"] == versions[1]["valid_from"]
                assert versions[1]["valid_to"] is None
                dlq.send_and_wait.assert_not_awaited()
            finally:
                await connection.close()

        asyncio.run(check())