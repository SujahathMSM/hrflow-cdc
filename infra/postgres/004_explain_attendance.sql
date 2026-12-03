BEGIN;

CREATE TEMP TABLE attendance_bench (
    LIKE marts.fact_attendance INCLUDING CONSTRAINTS
) PARTITION BY RANGE (work_date);

CREATE TEMP TABLE attendance_bench_jan PARTITION OF attendance_bench
FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');

CREATE TEMP TABLE attendance_bench_feb PARTITION OF attendance_bench
FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');

INSERT INTO attendance_bench (
    work_date, attendance_id, employee_id, recorded_at, minutes_worked
)
SELECT
    DATE '2026-01-01' + n % 59,
    n,
    n % 4000 + 1,
    TIMESTAMPTZ '2026-01-01 08:00:00+00' + (n % 59) * interval '1 day',
    480
FROM generate_series(1, 120000) AS series(n);

ANALYZE attendance_bench;

\echo Before the index
EXPLAIN (ANALYZE, BUFFERS)
SELECT sum(minutes_worked)
FROM attendance_bench
WHERE employee_id = 42
  AND work_date >= DATE '2026-02-01'
  AND work_date < DATE '2026-03-01';

CREATE INDEX ON attendance_bench (employee_id, work_date);

\echo After the index
EXPLAIN (ANALYZE, BUFFERS)
SELECT sum(minutes_worked)
FROM attendance_bench
WHERE employee_id = 42
  AND work_date >= DATE '2026-02-01'
  AND work_date < DATE '2026-03-01';

ROLLBACK;