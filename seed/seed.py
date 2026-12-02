import logging
import os
import signal
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from random import choice, sample
from threading import Event
from types import FrameType
from uuid import uuid4

import mysql.connector
from mysql.connector.abstracts import MySQLCursorAbstract
from pydantic import BaseModel, Field, SecretStr, ValidationError

logger = logging.getLogger("hrflow.seed")

NAMES = ("Alex Chen", "Jordan Silva", "Sam Perera", "Taylor Patel")
REASONS = (
    "Taking two days off for a family event.",
    "Requesting time off to recover from a cold.",
    "Taking a short holiday after the release.",
)


class Settings(BaseModel):
    mysql_host: str
    mysql_database: str
    mysql_user: str
    mysql_password: SecretStr
    seed_interval_seconds: float = Field(ge=0.1, le=3600)


def hire(cursor: MySQLCursorAbstract, department: int) -> int:
    cursor.execute(
        """
        INSERT INTO employees (department_id, full_name, email, salary_band, hired_on)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (
            department,
            choice(NAMES),
            f"{uuid4().hex}@hrflow.example",
            "B2",
            datetime.now(UTC).date(),
        ),
    )
    employee_id = cursor.lastrowid
    if employee_id is None:
        raise RuntimeError("MySQL did not return an employee ID")
    return employee_id


def employee_changes(cursor: MySQLCursorAbstract) -> Iterator[tuple[str, int]]:
    department, destination = sample((1, 2, 3), 2)
    employee_id = hire(cursor, department)
    yield "hire", employee_id

    cursor.execute(
        "UPDATE employees SET department_id = %s WHERE id = %s",
        (destination, employee_id),
    )
    yield "transfer", employee_id

    cursor.execute(
        "UPDATE employees SET salary_band = %s WHERE id = %s",
        ("B3", employee_id),
    )
    yield "salary_band_change", employee_id

    today = datetime.now(UTC).date()
    cursor.execute(
        """
        INSERT INTO leave_requests (employee_id, start_date, end_date, reason)
        VALUES (%s, %s, %s, %s)
        """,
        (
            employee_id,
            today + timedelta(days=7),
            today + timedelta(days=8),
            choice(REASONS),
        ),
    )
    yield "leave_requested", employee_id

    cursor.execute(
        """
        INSERT INTO attendance (employee_id, work_date, minutes_worked)
        VALUES (%s, %s, %s)
        """,
        (employee_id, today, choice((420, 450, 480))),
    )
    yield "attendance_recorded", employee_id

    temporary_employee_id = hire(cursor, department)
    yield "hire", temporary_employee_id

    cursor.execute("DELETE FROM employees WHERE id = %s", (temporary_employee_id,))
    yield "employee_deleted", temporary_employee_id


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        settings = Settings.model_validate(
            {name: os.environ.get(name.upper()) for name in Settings.model_fields}
        )
    except ValidationError as exc:
        invalid = [str(error["loc"][0]) for error in exc.errors(include_input=False)]
        logger.error("Missing or invalid setting: %s", ", ".join(invalid))
        return 2

    stop = Event()

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    try:
        with mysql.connector.connect(
            host=settings.mysql_host,
            database=settings.mysql_database,
            user=settings.mysql_user,
            password=settings.mysql_password.get_secret_value(),
            connection_timeout=5,
            autocommit=False,
        ) as connection, connection.cursor() as cursor:
            while not stop.is_set():
                for event, employee_id in employee_changes(cursor):
                    connection.commit()
                    logger.info("event=%s employee_id=%d", event, employee_id)
                    if stop.wait(settings.seed_interval_seconds):
                        return 0
    except mysql.connector.Error:
        logger.exception("Seed generator stopped after a MySQL error")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
