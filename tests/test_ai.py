import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from api import app
from model_api import ModelAPI
from sql_guard import guarded_query

LEAVE_TOTALS = (
    "SELECT department, sum(leave_days) AS total "
    "FROM reporting.leave_requests GROUP BY department"
)


def test_sql_guard_accepts_a_reporting_aggregate():
    assert guarded_query(LEAVE_TOTALS) == LEAVE_TOTALS


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM raw.cdc_events",
        "SELECT * FROM reporting.attendance; SELECT 1",
        "DELETE FROM reporting.attendance",
        "SELECT * INTO temp_result FROM reporting.attendance",
        "SELECT pg_sleep(1) FROM reporting.attendance",
    ],
)
def test_sql_guard_rejects_queries_outside_the_reporting_contract(sql):
    with pytest.raises(ValueError):
        guarded_query(sql)


@pytest.mark.parametrize(
    ("proposal", "expected_status"),
    [(LEAVE_TOTALS, 200), ("SELECT * FROM raw.cdc_events", 422)],
)
def test_ask_validates_mocked_model_output(monkeypatch, proposal, expected_status):
    monkeypatch.setenv("LLM_BASE_URL", "https://model.invalid/v1")
    monkeypatch.setenv("LLM_MODEL", "test-model")
    monkeypatch.setenv("LLM_API_KEY", "fake-key")

    connection = SimpleNamespace(fetch=AsyncMock(return_value=[
        {"department": "Engineering", "total": 60},
    ]))

    @asynccontextmanager
    async def transaction(*, readonly):
        assert readonly is True
        yield

    @asynccontextmanager
    async def acquire():
        yield connection

    connection.transaction = transaction
    monkeypatch.setattr(app.state, "pool", SimpleNamespace(acquire=acquire), raising=False)

    def mock_model(request):
        assert request.url.path == "/v1/chat/completions"
        assert request.headers["Authorization"] == "Bearer fake-key"
        assert json.loads(request.content)["response_format"]["type"] == "json_schema"
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": json.dumps({"sql": proposal})}}]},
        )

    async def request_ask():
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(mock_model)) as model_http,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as api_http,
        ):
            monkeypatch.setattr(app.state, "model", ModelAPI(model_http), raising=False)
            return await api_http.post("/ask", json={"question": "Leave days by department?"})

    response = asyncio.run(request_ask())

    assert response.status_code == expected_status
    if expected_status == 200:
        assert response.json() == {
            "sql": LEAVE_TOTALS,
            "rows": [{"department": "Engineering", "total": 60}],
            "truncated": False,
        }
        connection.fetch.assert_awaited_once_with(
            f"SELECT * FROM ({LEAVE_TOTALS}) AS answer LIMIT $1", 101
        )
    else:
        connection.fetch.assert_not_awaited()