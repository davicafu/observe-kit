-- Audit store (PRODUCT_SPEC.md §7.3, §8). Applied on every `compose up` by the
-- clickhouse-init service: tables are created once, views are recreated so this
-- file stays the source of truth.

CREATE DATABASE IF NOT EXISTS audit;

-- Source 1: the outbox, read live from Postgres with a read-only role.
-- apply.sh fills in the password; SHOW CREATE TABLE masks it.
-- The payload column is not mapped: payloads never enter the audit store.
CREATE TABLE IF NOT EXISTS audit.outbox_events
(
    id           UUID,
    aggregate_id UUID,
    event_type   String,
    created_at   DateTime64(6, 'UTC'),
    published_at Nullable(DateTime64(6, 'UTC'))
)
ENGINE = PostgreSQL('postgres:5432', 'orders', 'outbox', 'clickhouse_reader', '__CLICKHOUSE_READER_PASSWORD__');

-- Source 2: the broker, read by an observer consumer group that never commits
-- for the services. RawBLOB reads the value without parsing; it is discarded.
-- shortcut: topic name is fixed here; template it when a second topic is audited.
CREATE TABLE IF NOT EXISTS audit.kafka_order_events (raw String)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'order-events',
         kafka_group_name = 'observe-kit-audit',
         kafka_format = 'RawBLOB';

-- The Kafka engine can deliver a message twice after a failure, so rows are
-- deduplicated on their broker position (read with FINAL).
CREATE TABLE IF NOT EXISTS audit.broker_messages
(
    topic       LowCardinality(String),
    partition   UInt32,
    offset      UInt64,
    event_id    String,
    event_type  LowCardinality(String),
    producer    LowCardinality(String),
    trace_id    String,
    broker_ts   DateTime,
    ingested_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
ORDER BY (topic, partition, offset)
TTL broker_ts + INTERVAL 3 DAY;

DROP VIEW IF EXISTS audit.kafka_order_events_mv;
CREATE MATERIALIZED VIEW audit.kafka_order_events_mv TO audit.broker_messages AS
SELECT
    _topic AS topic,
    _partition AS partition,
    _offset AS offset,
    _headers.value[indexOf(_headers.name, 'event_id')] AS event_id,
    _headers.value[indexOf(_headers.name, 'event_type')] AS event_type,
    _headers.value[indexOf(_headers.name, 'producer')] AS producer,
    -- traceparent is 00-<trace id>-<span id>-<flags>
    substring(_headers.value[indexOf(_headers.name, 'traceparent')], 4, 32) AS trace_id,
    _timestamp AS broker_ts
FROM audit.kafka_order_events;

-- Source 3: the checkpoints, in otel.otel_logs (written by the collector).

-- Lifecycle: one row per (event_id, consumer group). An event no consumer has
-- touched yet has one row with an empty consumer_group. Producer-side columns
-- repeat on every row of the event.
CREATE TABLE IF NOT EXISTS audit.event_lifecycle
(
    event_id          String,
    consumer_group    LowCardinality(String),
    event_type        LowCardinality(String),
    trace_id          String,
    in_outbox         UInt8,
    committed_at      DateTime64(6, 'UTC'),
    outbox_published  UInt8,
    published         UInt32,
    broker_copies     UInt32,
    consumed          UInt32,
    processed         UInt32,
    failed            UInt32,
    discarded         UInt32,
    last_failed_at    DateTime64(9),
    last_processed_at DateTime64(9),
    refreshed_at      DateTime
)
ENGINE = MergeTree
ORDER BY (event_id, consumer_group);

-- Each refresh replaces the whole table atomically. The window matches the
-- otel_logs and broker_messages TTL (72 h).
-- shortcut: recomputes the full window every refresh; make it incremental when volume grows.
DROP VIEW IF EXISTS audit.event_lifecycle_mv;
CREATE MATERIALIZED VIEW audit.event_lifecycle_mv
REFRESH EVERY 30 SECOND
TO audit.event_lifecycle
AS
WITH
    checkpoints AS
    (
        SELECT
            LogAttributes['messaging.message.id'] AS event_id,
            LogAttributes['messaging.consumer.group.name'] AS consumer_group,
            LogAttributes['event_type'] AS event_type,
            TraceId AS trace_id,
            EventName AS name,
            Timestamp AS ts
        FROM otel.otel_logs
        WHERE EventName LIKE 'audit.event.%'
          AND Timestamp > now() - INTERVAL 3 DAY
          AND LogAttributes['messaging.message.id'] != ''
    ),
    producer AS
    (
        SELECT
            event_id,
            any(event_type) AS event_type,
            any(trace_id) AS trace_id,
            countIf(name = 'audit.event.published') AS published
        FROM checkpoints
        GROUP BY event_id
    ),
    consumer AS
    (
        SELECT
            event_id,
            consumer_group,
            countIf(name = 'audit.event.consumed') AS consumed,
            countIf(name = 'audit.event.processed') AS processed,
            countIf(name = 'audit.event.failed') AS failed,
            countIf(name = 'audit.event.discarded') AS discarded,
            maxIf(ts, name = 'audit.event.failed') AS last_failed_at,
            maxIf(ts, name = 'audit.event.processed') AS last_processed_at
        FROM checkpoints
        WHERE consumer_group != ''
        GROUP BY event_id, consumer_group
    ),
    broker AS
    (
        SELECT event_id, any(event_type) AS event_type, any(trace_id) AS trace_id, count() AS broker_copies
        FROM audit.broker_messages FINAL
        WHERE event_id != ''
        GROUP BY event_id
    ),
    outbox AS
    (
        SELECT
            toString(id) AS event_id,
            event_type,
            1 AS in_outbox,
            created_at AS committed_at,
            published_at IS NOT NULL AS outbox_published
        FROM audit.outbox_events
        WHERE created_at > now() - INTERVAL 3 DAY
    ),
    events AS
    (
        SELECT
            event_id,
            coalesce(nullIf(o.event_type, ''), nullIf(p.event_type, ''), b.event_type) AS event_type,
            coalesce(nullIf(p.trace_id, ''), b.trace_id) AS trace_id,
            o.in_outbox AS in_outbox,
            o.committed_at AS committed_at,
            o.outbox_published AS outbox_published,
            p.published AS published,
            b.broker_copies AS broker_copies
        FROM outbox AS o
        FULL OUTER JOIN producer AS p USING (event_id)
        FULL OUTER JOIN broker AS b USING (event_id)
    )
SELECT
    e.event_id AS event_id,
    c.consumer_group AS consumer_group,
    e.event_type AS event_type,
    e.trace_id AS trace_id,
    e.in_outbox AS in_outbox,
    e.committed_at AS committed_at,
    e.outbox_published AS outbox_published,
    e.published AS published,
    e.broker_copies AS broker_copies,
    c.consumed AS consumed,
    c.processed AS processed,
    c.failed AS failed,
    c.discarded AS discarded,
    c.last_failed_at AS last_failed_at,
    c.last_processed_at AS last_processed_at,
    now() AS refreshed_at
FROM events AS e
LEFT JOIN consumer AS c USING (event_id);

-- Anomaly rules (PRODUCT_SPEC.md §8.2). M1 implements three of them.
-- shortcut: the 60 s grace window is a literal; move it to a settings table when rules get tunable (M2).
CREATE OR REPLACE VIEW audit.anomalies AS
SELECT event_id, consumer_group, event_type, trace_id,
       'duplicate_publish' AS rule, 'info' AS severity,
       format('{} broker copies', toString(broker_copies)) AS detail,
       refreshed_at
FROM audit.event_lifecycle
WHERE broker_copies > 1
LIMIT 1 BY event_id
UNION ALL
SELECT event_id, consumer_group, event_type, trace_id,
       'duplicate_processing', 'error',
       format('processed {} times by {}', toString(processed), consumer_group),
       refreshed_at
FROM audit.event_lifecycle
WHERE processed > 1
UNION ALL
-- The consumer failed and stopped trying: no processed, no discard, and no new
-- failure within the grace window. A consumer still retrying (safe mode) keeps
-- emitting failed and is not reported here; that case is `late` (M2).
SELECT event_id, consumer_group, event_type, trace_id,
       'unrecovered_failure', 'error',
       format('{} failed, last at {}', toString(failed), toString(last_failed_at)),
       refreshed_at
FROM audit.event_lifecycle
WHERE failed > 0 AND processed = 0 AND discarded = 0
  AND last_failed_at < refreshed_at - INTERVAL 60 SECOND;

-- Read-only user for Grafana. It gets the tables the dashboards read, never the
-- Kafka engine table: a SELECT there would consume messages.
CREATE USER IF NOT EXISTS grafana IDENTIFIED WITH sha256_password BY '__CLICKHOUSE_READER_PASSWORD__';
ALTER USER grafana IDENTIFIED WITH sha256_password BY '__CLICKHOUSE_READER_PASSWORD__';
GRANT SELECT ON audit.anomalies TO grafana;
GRANT SELECT ON audit.event_lifecycle TO grafana;
GRANT SELECT ON audit.broker_messages TO grafana;
GRANT SELECT ON otel.otel_logs TO grafana;
GRANT SELECT ON otel.otel_traces TO grafana;
