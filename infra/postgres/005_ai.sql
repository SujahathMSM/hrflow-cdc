CREATE SCHEMA IF NOT EXISTS ai;
CREATE SCHEMA IF NOT EXISTS reporting;

CREATE TABLE IF NOT EXISTS ai.leave_classifications (
    leave_request_id bigint PRIMARY KEY,
    kafka_partition integer NOT NULL,
    kafka_offset bigint NOT NULL,
    category text NOT NULL CHECK (category IN ('medical', 'family', 'vacation', 'other')),
    summary text NOT NULL,
    model text NOT NULL,
    classified_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE VIEW reporting.leave_requests AS
SELECT
    coalesce(d.name, 'Unknown') AS department,
    f.requested_at, f.start_date, f.end_date, f.leave_days, f.status
FROM marts.fact_leave AS f
LEFT JOIN marts.dim_department AS d USING (department_id);

CREATE OR REPLACE VIEW reporting.attendance AS
SELECT
    coalesce(d.name, 'Unknown') AS department,
    f.work_date, f.minutes_worked
FROM marts.fact_attendance AS f
LEFT JOIN marts.dim_department AS d USING (department_id);

CREATE OR REPLACE VIEW reporting.pipeline_stats AS
SELECT
    (SELECT count(*) FROM raw.cdc_events) AS raw_events,
    (SELECT max(ingested_at) FROM raw.cdc_events) AS last_ingested_at,
    (SELECT raw_row_count FROM staging.warehouse_refresh_state) AS warehouse_raw_events,
    (SELECT count(*) FROM marts.fact_leave) AS leave_requests,
    (SELECT count(*) FROM marts.fact_attendance) AS attendance_records,
    (SELECT count(*) FROM ai.leave_classifications) AS classified_requests;

SELECT 'CREATE ROLE hrflow_reader LOGIN'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'hrflow_reader')
\gexec

\getenv reader_password AI_READER_PASSWORD
ALTER ROLE hrflow_reader PASSWORD :'reader_password';
ALTER ROLE hrflow_reader SET default_transaction_read_only = on;
ALTER ROLE hrflow_reader SET statement_timeout = '3s';
ALTER ROLE hrflow_reader SET search_path = pg_catalog;

GRANT USAGE ON SCHEMA reporting TO hrflow_reader;
GRANT SELECT ON reporting.leave_requests, reporting.attendance,
    reporting.pipeline_stats TO hrflow_reader;