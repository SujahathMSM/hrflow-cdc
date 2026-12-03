BEGIN ISOLATION LEVEL REPEATABLE READ;
LOCK TABLE staging.warehouse_refresh_state IN SHARE ROW EXCLUSIVE MODE;

SELECT
    count(*) AS new_raw_count,
    count(*) IS DISTINCT FROM (
        SELECT raw_row_count FROM staging.warehouse_refresh_state
    ) AS refresh_needed
FROM raw.cdc_events
\gset

\if :refresh_needed
INSERT INTO marts.dim_department (department_id, name, is_active)
SELECT
    entity_id::integer,
    coalesce(after_row, before_row)->>'name',
    operation <> 'd'
FROM staging.latest_rows
WHERE source_table = 'departments'
ON CONFLICT (department_id) DO UPDATE SET
    name = excluded.name,
    is_active = excluded.is_active;

UPDATE marts.dim_employee AS e
SET valid_to = v.valid_to
FROM staging.employee_versions AS v
WHERE v.kafka_offset = e.start_offset
  AND e.valid_to IS DISTINCT FROM v.valid_to;

INSERT INTO marts.dim_employee (
    employee_id, start_offset, department_id, full_name, email, salary_band,
    hired_on, valid_from, valid_to, from_snapshot
)
SELECT
    v.employee_id, v.kafka_offset, d.department_id, v.full_name, v.email,
    v.salary_band, v.hired_on, v.valid_from, v.valid_to, v.from_snapshot
FROM staging.employee_versions AS v
LEFT JOIN marts.dim_department AS d ON d.department_id = v.department_id
WHERE NOT EXISTS (
    SELECT 1 FROM marts.dim_employee AS e WHERE e.start_offset = v.kafka_offset
);

UPDATE marts.dim_employee AS e
SET department_id = d.department_id
FROM staging.employee_versions AS v
JOIN marts.dim_department AS d ON d.department_id = v.department_id
WHERE v.kafka_offset = e.start_offset
  AND e.department_id IS DISTINCT FROM d.department_id;

DO $$
DECLARE
    month_start date;
    partition_name text;
BEGIN
    FOR month_start IN
        SELECT DISTINCT date_trunc('month', work_date::timestamp)::date
        FROM staging.attendance_rows
    LOOP
        partition_name := 'fact_attendance_' || to_char(month_start, 'YYYYMM');
        IF to_regclass(format('marts.%I', partition_name)) IS NULL THEN
            EXECUTE format(
                'CREATE TABLE marts.%I PARTITION OF marts.fact_attendance
                 FOR VALUES FROM (%L) TO (%L)',
                partition_name,
                month_start,
                (month_start + interval '1 month')::date
            );
        END IF;
    END LOOP;
END
$$;

DELETE FROM marts.fact_leave;
INSERT INTO marts.fact_leave (
    leave_request_id, employee_id, employee_sk, department_id,
    requested_at, start_date, end_date, status
)
SELECT
    l.leave_request_id, l.employee_id, v.employee_sk, v.department_id,
    l.requested_at, l.start_date, l.end_date, l.status
FROM staging.leave_rows AS l
LEFT JOIN LATERAL marts.employee_version(
    l.employee_id, l.requested_at, l.from_snapshot
) AS v ON true;

DELETE FROM marts.fact_attendance;
INSERT INTO marts.fact_attendance (
    work_date, attendance_id, employee_id, employee_sk, department_id,
    recorded_at, minutes_worked
)
SELECT
    a.work_date, a.attendance_id, a.employee_id, v.employee_sk,
    v.department_id, a.recorded_at, a.minutes_worked
FROM staging.attendance_rows AS a
LEFT JOIN LATERAL marts.employee_version(
    a.employee_id, a.recorded_at, a.from_snapshot
) AS v ON true;

UPDATE staging.warehouse_refresh_state
SET raw_row_count = :new_raw_count;
\endif

COMMIT;
\if :refresh_needed
\echo Warehouse refreshed through :new_raw_count raw records.
\endif