from dataclasses import dataclass
from typing import Literal, Self

from pydantic import BaseModel, Field, model_validator

SOURCE_TOPICS = {
    f"hrflow.hr.{table}": table
    for table in ("departments", "employees", "leave_requests", "attendance")
}
MAX_BIGINT = 2**63 - 1


class RowIdentity(BaseModel):
    id: int = Field(gt=0, le=MAX_BIGINT)


class Source(BaseModel):
    connector: Literal["mysql"]
    name: Literal["hrflow"]
    db: Literal["hr"]
    table: Literal["departments", "employees", "leave_requests", "attendance"]
    ts_ms: int = Field(ge=0, le=MAX_BIGINT)


class Envelope(BaseModel):
    before: RowIdentity | None
    after: RowIdentity | None
    op: Literal["r", "c", "u", "d"]
    source: Source

    @model_validator(mode="after")
    def validate_row_images(self) -> Self:
        expected = {
            "r": (False, True),
            "c": (False, True),
            "u": (True, True),
            "d": (True, False),
        }
        if (self.before is not None, self.after is not None) != expected[self.op]:
            raise ValueError("before and after do not match the operation")
        return self


@dataclass(frozen=True)
class RawEvent:
    source_table: str
    operation: str
    key_json: str
    payload_json: str | None
    source_ts_ms: int | None


def parse_record(topic: str, key: bytes | None, value: bytes | None) -> RawEvent:
    table = SOURCE_TOPICS[topic]
    if key is None:
        raise ValueError("missing Kafka key")

    identity = RowIdentity.model_validate_json(key, strict=True)
    key_json = key.decode("utf-8")

    if value is None:
        return RawEvent(table, "tombstone", key_json, None, None)

    envelope = Envelope.model_validate_json(value, strict=True)
    if envelope.source.table != table:
        raise ValueError("source table does not match the topic")

    for row in (envelope.before, envelope.after):
        if row is not None and row.id != identity.id:
            raise ValueError("row ID does not match the Kafka key")

    return RawEvent(
        source_table=table,
        operation=envelope.op,
        key_json=key_json,
        payload_json=value.decode("utf-8"),
        source_ts_ms=envelope.source.ts_ms,
    )