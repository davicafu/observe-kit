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
    msg_key     String,
    broker_ts   DateTime,
    ingested_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
ORDER BY (topic, partition, offset)
TTL broker_ts + INTERVAL 3 DAY;
-- Added in M2; tables created by M1 get it here.
ALTER TABLE audit.broker_messages ADD COLUMN IF NOT EXISTS msg_key String AFTER trace_id;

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
    _key AS msg_key,
    _timestamp AS broker_ts
FROM audit.kafka_order_events;

-- Source 3: the checkpoints, in otel.otel_logs (written by the collector).

-- Rule settings (§8.2: "Grace windows and thresholds are configuration, not
-- code"). Defaults are inserted once; change a value with
--   INSERT INTO audit.settings VALUES ('freshness_seconds', 45, now())
-- and the next refresh and the anomalies view pick it up.
CREATE TABLE IF NOT EXISTS audit.settings
(
    name       String,
    value      UInt32,
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY name;

INSERT INTO audit.settings (name, value)
SELECT name, value
FROM values('name String, value UInt32',
    ('grace_seconds', 60),                     -- in-flight events are not judged before this
    ('freshness_seconds', 30),                 -- late: processed more than this after committed (§9)
    ('completeness_objective_permille', 999),  -- §9: 99.9 %
    ('freshness_objective_permille', 990),     -- §9: 99 %
    -- Burn-rate alert windows; `make slo-demo` shortens them, `make slo-normal` restores these.
    ('slo_long_window_seconds', 3600),
    ('slo_short_window_seconds', 300))
WHERE name NOT IN (SELECT name FROM audit.settings);

-- Lifecycle: one row per (event_id, consumer group) for every consumer group
-- seen in the window, so an event a group never touched still has its row.
-- Before any consumer exists, events have one row with an empty group.
-- Producer-side columns repeat on every row of the event. The table is derived
-- and fully replaced on every refresh, so it is recreated on every apply.
DROP VIEW IF EXISTS audit.event_lifecycle_mv;
DROP TABLE IF EXISTS audit.event_lifecycle;
CREATE TABLE audit.event_lifecycle
(
    event_id           String,
    consumer_group     LowCardinality(String),
    event_type         LowCardinality(String),
    trace_id           String,
    in_outbox          UInt8,
    committed_at       DateTime64(6, 'UTC'),
    outbox_published   UInt8,
    published          UInt32,
    broker_copies      UInt32,
    msg_key            String,
    partition          UInt32,
    first_offset       UInt64,
    first_broker_ts    DateTime,
    consumed           UInt32,
    processed          UInt32,
    failed             UInt32,
    discarded          UInt32,
    first_processed_at DateTime64(9),
    last_processed_at  DateTime64(9),
    last_failed_at     DateTime64(9),
    -- The group consumed a later offset of this partition: it moved past the event.
    group_passed       UInt8,
    refreshed_at       DateTime
)
ENGINE = MergeTree
ORDER BY (event_id, consumer_group);

-- The window matches the otel_logs and broker_messages TTL (72 h).
-- shortcut: recomputes the full window every refresh; make it incremental when volume grows.
CREATE MATERIALIZED VIEW audit.event_lifecycle_mv
REFRESH EVERY 30 SECOND
TO audit.event_lifecycle
AS
WITH
    -- DISTINCT: the collector exports at least once, so a retried batch stores
    -- identical rows twice. Two real checkpoints never share a nanosecond timestamp.
    checkpoints AS
    (
        SELECT DISTINCT
            LogAttributes['messaging.message.id'] AS event_id,
            LogAttributes['messaging.consumer.group.name'] AS consumer_group,
            LogAttributes['event_type'] AS event_type,
            toUInt32OrZero(LogAttributes['messaging.destination.partition.id']) AS partition,
            toUInt64OrZero(LogAttributes['messaging.kafka.offset']) AS offset,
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
            minIf(ts, name = 'audit.event.processed') AS first_processed_at,
            maxIf(ts, name = 'audit.event.processed') AS last_processed_at,
            maxIf(ts, name = 'audit.event.failed') AS last_failed_at
        FROM checkpoints
        WHERE consumer_group != ''
        GROUP BY event_id, consumer_group
    ),
    groups AS
    (
        SELECT arrayJoin(if(empty(gs), [''], gs)) AS consumer_group
        FROM (SELECT groupUniqArray(consumer_group) AS gs FROM checkpoints WHERE consumer_group != '')
    ),
    -- How far each group has read each partition, and since when it reads it.
    positions AS
    (
        SELECT consumer_group, partition, max(offset) AS max_offset, min(ts) AS first_seen
        FROM checkpoints
        WHERE name = 'audit.event.consumed'
        GROUP BY consumer_group, partition
    ),
    broker AS
    (
        SELECT
            event_id,
            any(event_type) AS event_type,
            any(trace_id) AS trace_id,
            count() AS broker_copies,
            any(msg_key) AS msg_key,
            argMin(partition, offset) AS partition,
            min(offset) AS first_offset,
            min(broker_ts) AS first_broker_ts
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
            b.broker_copies AS broker_copies,
            b.msg_key AS msg_key,
            b.partition AS partition,
            b.first_offset AS first_offset,
            b.first_broker_ts AS first_broker_ts
        FROM outbox AS o
        FULL OUTER JOIN producer AS p USING (event_id)
        FULL OUTER JOIN broker AS b USING (event_id)
    )
SELECT
    e.event_id AS event_id,
    g.consumer_group AS consumer_group,
    e.event_type AS event_type,
    e.trace_id AS trace_id,
    e.in_outbox AS in_outbox,
    e.committed_at AS committed_at,
    e.outbox_published AS outbox_published,
    e.published AS published,
    e.broker_copies AS broker_copies,
    e.msg_key AS msg_key,
    e.partition AS partition,
    e.first_offset AS first_offset,
    e.first_broker_ts AS first_broker_ts,
    c.consumed AS consumed,
    c.processed AS processed,
    c.failed AS failed,
    c.discarded AS discarded,
    c.first_processed_at AS first_processed_at,
    c.last_processed_at AS last_processed_at,
    c.last_failed_at AS last_failed_at,
    e.broker_copies > 0 AND pos.max_offset > e.first_offset AND e.first_broker_ts >= pos.first_seen AS group_passed,
    now() AS refreshed_at
FROM events AS e
CROSS JOIN groups AS g
LEFT JOIN consumer AS c ON c.event_id = e.event_id AND c.consumer_group = g.consumer_group
LEFT JOIN positions AS pos ON pos.consumer_group = g.consumer_group AND pos.partition = e.partition
SETTINGS join_use_nulls = 0;

-- Anomaly rules (PRODUCT_SPEC.md §8.2). Severity: error (data lost or
-- processed twice), warning (needs attention, nothing lost yet), info (expected
-- under at-least-once delivery).
CREATE OR REPLACE VIEW audit.anomalies AS
WITH
    (SELECT argMax(value, updated_at) FROM audit.settings WHERE name = 'grace_seconds') AS grace,
    (SELECT argMax(value, updated_at) FROM audit.settings WHERE name = 'freshness_seconds') AS freshness,
    -- The broker source starts when the observer group first read the topic;
    -- older outbox rows cannot be checked against it.
    (SELECT min(broker_ts) FROM audit.broker_messages) AS broker_since
SELECT event_id, consumer_group, event_type, trace_id,
       'stuck_in_outbox' AS rule, 'error' AS severity,
       format('committed {} s ago, not published', toString(dateDiff('second', committed_at, refreshed_at))) AS detail,
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
-- No sign of publication from any source: the producer's published checkpoint
-- arrives before the broker copy is ingested and before the row is marked.
WHERE in_outbox = 1 AND outbox_published = 0 AND published = 0 AND broker_copies = 0
  AND committed_at < refreshed_at - toIntervalSecond(grace)
LIMIT 1 BY event_id
UNION ALL
SELECT event_id, consumer_group, event_type, trace_id,
       'lost_before_broker', 'error',
       'marked as published in the outbox, absent from the broker',
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
WHERE in_outbox = 1 AND outbox_published = 1 AND broker_copies = 0
  AND committed_at >= broker_since
  AND committed_at < refreshed_at - toIntervalSecond(grace)
LIMIT 1 BY event_id
UNION ALL
SELECT event_id, consumer_group, event_type, trace_id,
       'duplicate_publish', 'info',
       format('{} broker copies', toString(broker_copies)),
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
WHERE broker_copies > 1
LIMIT 1 BY event_id
UNION ALL
-- The broker holds the event but its producer reported nothing: telemetry was
-- lost (collector down past the SDK retries) or the producer is not
-- instrumented. Delivery may be fine; the audit trail for it is not. Events
-- near the 72 h edge are left out because their checkpoints may have expired.
SELECT event_id, consumer_group, event_type, trace_id,
       'missing_checkpoint', 'warning',
       'in the broker, no published checkpoint from its producer',
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
WHERE broker_copies > 0 AND published = 0
  AND first_broker_ts < refreshed_at - toIntervalSecond(grace)
  AND first_broker_ts > refreshed_at - INTERVAL 71 HOUR
LIMIT 1 BY event_id
UNION ALL
-- The group read past the event but left no outcome for it: it was skipped or
-- the consumer died mid-processing after committing.
SELECT event_id, consumer_group, event_type, trace_id,
       'lost_in_consumer', 'error',
       format('{} moved past offset {} of partition {}', consumer_group, toString(first_offset), toString(partition)),
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
WHERE group_passed AND processed = 0 AND failed = 0 AND discarded = 0
  AND first_broker_ts < refreshed_at - toIntervalSecond(grace)
UNION ALL
-- The consumer failed and stopped trying: no processed, no discard, and no new
-- failure within the grace window. A consumer still retrying keeps emitting
-- failed and is reported as late instead.
SELECT event_id, consumer_group, event_type, trace_id,
       'unrecovered_failure', 'error',
       format('{} failed, last at {}', toString(failed), toString(last_failed_at)),
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
WHERE failed > 0 AND processed = 0 AND discarded = 0
  AND last_failed_at < refreshed_at - toIntervalSecond(grace)
UNION ALL
SELECT event_id, consumer_group, event_type, trace_id,
       'duplicate_processing', 'error',
       format('processed {} times by {}', toString(processed), consumer_group),
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
WHERE processed > 1
UNION ALL
-- Processed after the freshness threshold, or still being retried past it.
SELECT event_id, consumer_group, event_type, trace_id,
       'late', 'warning',
       if(processed > 0,
          format('processed {} s after commit', toString(dateDiff('second', committed_at, first_processed_at))),
          format('still failing {} s after commit', toString(dateDiff('second', committed_at, refreshed_at)))),
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
WHERE in_outbox = 1
  AND ((processed > 0 AND first_processed_at > committed_at + toIntervalSecond(freshness))
    OR (processed = 0 AND discarded = 0 AND failed > 0
        AND last_failed_at >= refreshed_at - toIntervalSecond(grace)
        AND committed_at < refreshed_at - toIntervalSecond(freshness)))
UNION ALL
-- For one key and group, an event processed before an earlier offset.
SELECT event_id, consumer_group, event_type, trace_id,
       'out_of_order', 'warning',
       format('offset {} processed before offset {} (key {})', toString(first_offset), toString(prev_offset), msg_key),
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM
(
    SELECT *, max(first_offset) OVER (PARTITION BY consumer_group, msg_key ORDER BY first_processed_at
                                      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_offset
    FROM audit.event_lifecycle
    WHERE processed > 0 AND msg_key != ''
)
WHERE prev_offset > first_offset
UNION ALL
SELECT event_id, consumer_group, event_type, trace_id,
       'discarded', 'warning',
       format('discarded by {}', consumer_group),
       toDateTime(if(in_outbox = 1, committed_at, first_broker_ts)) AS event_at,
       refreshed_at
FROM audit.event_lifecycle
WHERE discarded > 0
UNION ALL
-- A broker message with no event_id cannot be reconciled; it is identified by
-- its broker position instead (the subquery keeps the alias from shadowing
-- the event_id column in the filter).
SELECT format('{}/{}/{}', topic, toString(partition), toString(offset)) AS event_id,
       '' AS consumer_group, event_type, trace_id,
       'unidentified', 'error',
       format('no event_id header (producer "{}")', producer),
       broker_ts,
       now()
FROM (SELECT * FROM audit.broker_messages FINAL WHERE event_id = '' AND broker_ts > now() - INTERVAL 3 DAY);


-- Audit SLIs (PRODUCT_SPEC.md §9) per consumer group and window, leaving out
-- events still inside the grace window. Windows: `long` and `short` (the
-- burn-rate alert pair, from audit.settings) and `24h` for the dashboard.
-- Burn rate = error rate / error budget: 1 spends the budget exactly over the
-- SLO period; 14.4 spends a 30-day budget in about 2 days.
CREATE OR REPLACE VIEW audit.slo AS
WITH
    (SELECT argMax(value, updated_at) FROM audit.settings WHERE name = 'grace_seconds') AS grace,
    (SELECT argMax(value, updated_at) FROM audit.settings WHERE name = 'freshness_seconds') AS freshness_threshold,
    (SELECT argMax(value, updated_at) FROM audit.settings WHERE name = 'completeness_objective_permille') / 1000 AS completeness_objective,
    (SELECT argMax(value, updated_at) FROM audit.settings WHERE name = 'freshness_objective_permille') / 1000 AS freshness_objective
SELECT
    l.consumer_group AS consumer_group,
    w.window AS window,
    w.seconds AS window_seconds,
    count() AS events,
    countIf(l.processed > 0 OR l.discarded > 0) / events AS completeness,
    countIf(l.processed > 0 AND l.first_processed_at <= l.committed_at + toIntervalSecond(freshness_threshold)) / events AS freshness,
    completeness_objective,
    freshness_objective,
    (1 - completeness) / (1 - completeness_objective) AS completeness_burn,
    (1 - freshness) / (1 - freshness_objective) AS freshness_burn
FROM audit.event_lifecycle AS l
CROSS JOIN
(
    SELECT replaceRegexpOne(name, '^slo_(.*)_window_seconds$', '\1') AS window, argMax(value, updated_at) AS seconds
    FROM audit.settings
    WHERE name IN ('slo_long_window_seconds', 'slo_short_window_seconds')
    GROUP BY name
    UNION ALL
    SELECT '24h', 86400
) AS w
WHERE l.in_outbox = 1 AND l.consumer_group != ''
  AND l.committed_at > now() - toIntervalSecond(w.seconds)
  AND l.committed_at < l.refreshed_at - toIntervalSecond(grace)
GROUP BY consumer_group, window, window_seconds;

-- Read-only user for Grafana. It gets the tables the dashboards read, never the
-- Kafka engine table: a SELECT there would consume messages.
CREATE USER IF NOT EXISTS grafana IDENTIFIED WITH sha256_password BY '__CLICKHOUSE_READER_PASSWORD__';
ALTER USER grafana IDENTIFIED WITH sha256_password BY '__CLICKHOUSE_READER_PASSWORD__';
GRANT SELECT ON audit.anomalies TO grafana;
GRANT SELECT ON audit.event_lifecycle TO grafana;
GRANT SELECT ON audit.broker_messages TO grafana;
GRANT SELECT ON audit.settings TO grafana;
GRANT SELECT ON audit.slo TO grafana;
GRANT SELECT ON otel.otel_logs TO grafana;
GRANT SELECT ON otel.otel_traces TO grafana;
-- For the "Broker observer stalled" alert: is the Kafka engine consuming?
-- system.kafka_consumers only lists tables the user can see; SHOW TABLES makes
-- the Kafka engine table visible without granting SELECT on it.
GRANT SHOW TABLES ON audit.kafka_order_events TO grafana;
GRANT SELECT(database, table, `assignments.partition_id`, last_poll_time) ON system.kafka_consumers TO grafana;
