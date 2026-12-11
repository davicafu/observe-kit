# Runbook: Broker observer stalled

Alert `Broker observer stalled` fires when, for 3 minutes, no ClickHouse Kafka engine consumer of `audit.kafka_order_events` holds partitions and has polled in the last minute.

- Data: `SELECT * FROM system.kafka_consumers WHERE table = 'kafka_order_events'` in ClickHouse, and `kafka-consumer-groups.sh --describe --group observe-kit-audit --state` in the `kafka` container.

## What it means

observe-kit has stopped reading the topic, so `audit.broker_messages` gets no new rows. Delivery itself may be fine. Every event published meanwhile looks `lost_before_broker`, and that blames the producer for a failure of the observer. Treat those anomalies as unconfirmed until the observer catches up.

The known cause is [confluentinc/librdkafka#5301](https://github.com/confluentinc/librdkafka/issues/5301), present in the librdkafka that ClickHouse bundles. When the KRaft controller fences the broker, the broker answers Metadata with no brokers. The client then drops every broker it knows and never reconnects. The ClickHouse log shows `Can't get assignment. Will keep trying.` over and over, and the group `observe-kit-audit` has no members.

The lab sets `KAFKA_BROKER_SESSION_TIMEOUT_MS` to 60 s so that a VM stall of a few seconds no longer fences the single broker. A longer freeze can still do it.

## Steps

1. Confirm: the group has no members (`--state` shows `Empty`), and the ClickHouse error log shows `Can't get assignment`.
2. Check the trigger in the `kafka` container: `grep 'Fencing broker' /opt/kafka/logs/controller.log`.
3. Recreate the consumer: `make observer-reset` (`DETACH` and `ATTACH` of `audit.kafka_order_events`). The group keeps its committed offsets, so no message is skipped.

## Verify

`system.kafka_consumers` shows 3 assigned partitions within a minute, the group lag drops to 0, and the `lost_before_broker` anomalies from the gap disappear at the next refresh of `audit.event_lifecycle_mv`.
