import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from aiokafka import ConsumerRecord

from models import parse_record
from worker import DLQ_TOPIC, store_or_dead_letter

TOPIC = "hrflow.hr.employees"
KEY = b'{"id":135}'
ROW = {"id": 135}
SOURCE = {
    "connector": "mysql",
    "name": "hrflow",
    "db": "hr",
    "table": "employees",
    "ts_ms": 1796204088000,
}


@pytest.mark.parametrize(
    ("operation", "before", "after"),
    [
        ("r", None, ROW),
        ("c", None, ROW),
        ("u", ROW, ROW),
        ("d", ROW, None),
    ],
)
def test_valid_row_images(operation, before, after):
    payload = {"op": operation, "before": before, "after": after, "source": SOURCE}
    event = parse_record(TOPIC, KEY, json.dumps(payload).encode())

    assert event.operation == operation
    assert event.source_table == "employees"
    assert json.loads(event.payload_json) == payload


def test_tombstone_and_json_null_are_distinct():
    event = parse_record(TOPIC, KEY, None)
    assert event.operation == "tombstone"
    assert event.payload_json is None

    with pytest.raises(ValueError):
        parse_record(TOPIC, KEY, b"null")


def test_update_rejects_a_row_that_does_not_match_the_key():
    payload = {"op": "u", "before": ROW, "after": {"id": 136}, "source": SOURCE}
    with pytest.raises(ValueError, match="row ID does not match the Kafka key"):
        parse_record(TOPIC, KEY, json.dumps(payload).encode())


def test_invalid_json_routes_to_dlq():
    db = AsyncMock()
    producer = AsyncMock()
    record = ConsumerRecord(
        topic=TOPIC,
        partition=0,
        offset=117,
        timestamp=1796204088000,
        timestamp_type=0,
        key=KEY,
        value=b"not-json",
        checksum=None,
        serialized_key_size=len(KEY),
        serialized_value_size=len(b"not-json"),
        headers=(),
    )

    asyncio.run(store_or_dead_letter(db, producer, record))

    db.fetchval.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    call = producer.send_and_wait.await_args
    assert call.args == (DLQ_TOPIC,)
    assert call.kwargs["key"] == b"hrflow.hr.employees:0:117"
    assert json.loads(call.kwargs["value"]) == {
        "source_topic": TOPIC,
        "source_partition": 0,
        "source_offset": 117,
        "reason": "record: json_invalid",
        "key_base64": "eyJpZCI6MTM1fQ==",
        "value_base64": "bm90LWpzb24=",
    }