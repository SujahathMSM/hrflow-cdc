import asyncio
import base64
import json
import logging
import os
import signal

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord
from pydantic import ValidationError

from models import SOURCE_TOPICS, parse_record

logger = logging.getLogger("hrflow.raw")

DLQ_TOPIC = "hrflow.raw.dlq"
INSERT_EVENT = """
INSERT INTO raw.cdc_events (
    topic, partition_id, kafka_offset, kafka_ts_ms, source_table,
    operation, message_key, payload, source_ts_ms
)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9)
ON CONFLICT (topic, partition_id, kafka_offset) DO NOTHING
RETURNING 1
"""


def encode_bytes(value: bytes | None) -> str | None:
    return None if value is None else base64.b64encode(value).decode("ascii")


def error_reason(exc: ValueError | asyncpg.DataError) -> str:
    if isinstance(exc, ValidationError):
        error = exc.errors(include_input=False, include_context=False)[0]
        path = ".".join(str(part) for part in error["loc"]) or "record"
        return f"{path}: {error['type']}"
    if isinstance(exc, asyncpg.DataError):
        return f"PostgreSQL rejected record data (SQLSTATE {exc.sqlstate})"
    return str(exc)


async def store_or_dead_letter(
    connection: asyncpg.Connection,
    producer: AIOKafkaProducer,
    record: ConsumerRecord[bytes | None, bytes | None],
) -> None:
    address = f"{record.topic}:{record.partition}:{record.offset}"

    try:
        event = parse_record(record.topic, record.key, record.value)
        inserted = await connection.fetchval(
            INSERT_EVENT,
            record.topic,
            record.partition,
            record.offset,
            record.timestamp,
            event.source_table,
            event.operation,
            event.key_json,
            event.payload_json,
            event.source_ts_ms,
        )
    except (ValueError, asyncpg.DataError) as exc:
        reason = error_reason(exc)
        message = {
            "source_topic": record.topic,
            "source_partition": record.partition,
            "source_offset": record.offset,
            "reason": reason,
            "key_base64": encode_bytes(record.key),
            "value_base64": encode_bytes(record.value),
        }
        await producer.send_and_wait(
            DLQ_TOPIC,
            key=address.encode("utf-8"),
            value=json.dumps(message).encode("utf-8"),
        )
        logger.warning("dead_lettered address=%s reason=%s", address, reason)
    else:
        outcome = "stored" if inserted == 1 else "duplicate"
        logger.info("%s address=%s op=%s", outcome, address, event.operation)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    group_id = os.environ["RAW_KAFKA_GROUP_ID"]
    connection = await asyncpg.connect(
        host=os.environ["PGHOST"],
        database=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
        timeout=10,
        command_timeout=15,
    )
    try:
        async with (
            AIOKafkaProducer(
                bootstrap_servers=bootstrap_servers,
                enable_idempotence=True,
                max_request_size=3_000_000,
            ) as producer,
            AIOKafkaConsumer(
                *SOURCE_TOPICS,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            ) as consumer,
        ):
            logger.info("consumer started group=%s", group_id)
            while not stop.is_set():
                batches = await consumer.getmany(timeout_ms=1000, max_records=25)
                for partition, records in batches.items():
                    for record in records:
                        if stop.is_set():
                            return
                        await store_or_dead_letter(connection, producer, record)
                        await consumer.commit({partition: record.offset + 1})
    finally:
        await connection.close(timeout=5)


if __name__ == "__main__":
    asyncio.run(main())