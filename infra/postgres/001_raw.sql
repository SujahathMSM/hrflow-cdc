CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.cdc_events (
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    kafka_offset bigint NOT NULL CHECK (kafka_offset >= 0),
    kafka_ts_ms bigint NOT NULL,
    source_table text NOT NULL,
    operation text NOT NULL,
    message_key jsonb NOT NULL,
    payload jsonb,
    source_ts_ms bigint,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition_id, kafka_offset),
    CHECK (
        (operation = 'tombstone' AND payload IS NULL AND source_ts_ms IS NULL)
        OR
        (operation IN ('r', 'c', 'u', 'd') AND payload IS NOT NULL AND source_ts_ms IS NOT NULL)
    )
);