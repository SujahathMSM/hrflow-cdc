CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

CREATE OR REPLACE VIEW staging.hr_changes AS
SELECT
    source_table,
    kafka_offset,
    (message_key->>'id')::bigint AS entity_id,
    operation,
    to_timestamp(source_ts_ms / 1000.0) AS source_at,
    NULLIF(payload->'before', 'null'::jsonb) AS before_row,
    NULLIF(payload->'after', 'null'::jsonb) AS after_row
FROM raw.cdc_events
WHERE operation IN ('r', 'c', 'u', 'd');

CREATE OR REPLACE VIEW staging.latest_rows AS
SELECT DISTINCT ON (source_table, entity_id)
    source_table,
    entity_id,
    operation,
    before_row,
    after_row,
    first_value(operation) OVER (
        PARTITION BY source_table, entity_id ORDER BY kafka_offset
    ) = 'r' AS from_snapshot
FROM staging.hr_changes
WHERE source_table IN ('departments', 'leave_requests', 'attendance')
ORDER BY source_table, entity_id, kafka_offset DESC;

CREATE OR REPLACE VIEW staging.employee_versions AS
WITH changes AS (
    SELECT
        entity_id AS employee_id,
        kafka_offset,
        operation,
        (after_row->>'department_id')::integer AS department_id,
        after_row->>'full_name' AS full_name,
        after_row->>'email' AS email,
        after_row->>'salary_band' AS salary_band,
        DATE '1970-01-01' + (after_row->>'hired_on')::integer AS hired_on,
        CASE
            WHEN operation IN ('r', 'd') THEN source_at
            ELSE (after_row->>'updated_at')::timestamptz
        END AS changed_at
    FROM staging.hr_changes
    WHERE source_table = 'employees'
      AND (
          operation <> 'u'
          OR (before_row - 'created_at' - 'updated_at')
             IS DISTINCT FROM (after_row - 'created_at' - 'updated_at')
      )
), ordered AS (
    SELECT *,
        max(changed_at) OVER (
            PARTITION BY employee_id ORDER BY kafka_offset
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS valid_from
    FROM changes
), bounded AS (
    SELECT *,
        lead(valid_from) OVER (
            PARTITION BY employee_id ORDER BY kafka_offset
        ) AS valid_to
    FROM ordered
)
SELECT
    employee_id, kafka_offset, department_id, full_name, email, salary_band,
    hired_on, valid_from, valid_to, operation = 'r' AS from_snapshot
FROM bounded
WHERE operation <> 'd';

CREATE OR REPLACE VIEW staging.leave_rows AS
SELECT
    entity_id AS leave_request_id,
    (after_row->>'employee_id')::bigint AS employee_id,
    (after_row->>'created_at')::timestamptz AS requested_at,
    DATE '1970-01-01' + (after_row->>'start_date')::integer AS start_date,
    DATE '1970-01-01' + (after_row->>'end_date')::integer AS end_date,
    after_row->>'status' AS status,
    from_snapshot
FROM staging.latest_rows
WHERE source_table = 'leave_requests' AND operation <> 'd';

CREATE OR REPLACE VIEW staging.attendance_rows AS
SELECT
    entity_id AS attendance_id,
    (after_row->>'employee_id')::bigint AS employee_id,
    DATE '1970-01-01' + (after_row->>'work_date')::integer AS work_date,
    (after_row->>'recorded_at')::timestamptz AS recorded_at,
    (after_row->>'minutes_worked')::smallint AS minutes_worked,
    from_snapshot
FROM staging.latest_rows
WHERE source_table = 'attendance' AND operation <> 'd';

CREATE TABLE IF NOT EXISTS marts.dim_department (
    department_id integer PRIMARY KEY,
    name text NOT NULL,
    is_active boolean NOT NULL
);

CREATE TABLE IF NOT EXISTS marts.dim_employee (
    employee_sk bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    employee_id bigint NOT NULL,
    start_offset bigint NOT NULL UNIQUE,
    department_id integer REFERENCES marts.dim_department (department_id),
    full_name text NOT NULL,
    email text NOT NULL,
    salary_band text NOT NULL,
    hired_on date NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    from_snapshot boolean NOT NULL,
    CHECK (valid_to IS NULL OR valid_to >= valid_from)
);

CREATE UNIQUE INDEX IF NOT EXISTS dim_employee_one_current
    ON marts.dim_employee (employee_id) WHERE valid_to IS NULL;

CREATE INDEX IF NOT EXISTS dim_employee_as_of
    ON marts.dim_employee (employee_id, valid_from DESC);

CREATE OR REPLACE FUNCTION marts.employee_version(
    bigint, timestamptz, boolean
)
RETURNS TABLE (employee_sk bigint, department_id integer)
LANGUAGE sql STABLE
AS $$
    SELECT e.employee_sk, e.department_id
    FROM marts.dim_employee AS e
    WHERE e.employee_id = $1
      AND (
          ($3 AND e.from_snapshot)
          OR (
              NOT $3 AND e.valid_from <= $2
              AND (e.valid_to IS NULL OR $2 < e.valid_to)
          )
      )
    ORDER BY e.valid_from DESC, e.start_offset DESC
    LIMIT 1
$$;

CREATE TABLE IF NOT EXISTS marts.fact_leave (
    leave_request_id bigint PRIMARY KEY,
    employee_id bigint NOT NULL,
    employee_sk bigint REFERENCES marts.dim_employee (employee_sk),
    department_id integer REFERENCES marts.dim_department (department_id),
    requested_at timestamptz NOT NULL,
    start_date date NOT NULL,
    end_date date NOT NULL,
    leave_days integer GENERATED ALWAYS AS (end_date - start_date + 1) STORED,
    status text NOT NULL,
    CHECK (end_date >= start_date)
);

CREATE TABLE IF NOT EXISTS marts.fact_attendance (
    work_date date NOT NULL,
    attendance_id bigint NOT NULL,
    employee_id bigint NOT NULL,
    employee_sk bigint REFERENCES marts.dim_employee (employee_sk),
    department_id integer REFERENCES marts.dim_department (department_id),
    recorded_at timestamptz NOT NULL,
    minutes_worked smallint NOT NULL CHECK (minutes_worked BETWEEN 0 AND 1440),
    PRIMARY KEY (work_date, attendance_id)
) PARTITION BY RANGE (work_date);

CREATE INDEX IF NOT EXISTS fact_attendance_employee_day
    ON marts.fact_attendance (employee_id, work_date);

CREATE TABLE IF NOT EXISTS staging.warehouse_refresh_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    raw_row_count bigint NOT NULL
);

INSERT INTO staging.warehouse_refresh_state (raw_row_count)
VALUES (0)
ON CONFLICT (singleton) DO NOTHING;