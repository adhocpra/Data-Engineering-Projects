---
title: Streaming and Kafka Concepts
topic: streaming
---
# Streaming and Kafka Concepts
Apache Kafka is a distributed event log. Producers append events to topics, topics are split into partitions for parallelism, and consumers read at their own pace while tracking offsets. Events are retained for a configurable window, so a consumer can replay history after a bug fix.
## Delivery semantics
At-most-once delivery can lose events. At-least-once delivery can duplicate them, so consumers must be idempotent, typically by deduplicating on an event identifier. Exactly-once semantics combine idempotent producers with transactions, at a throughput cost. Most production pipelines choose at-least-once plus idempotent sinks because it is simpler to reason about and cheaper to operate.
## Schema discipline
Streaming does not relax schema discipline; it raises the stakes. A schema registry enforces compatibility so a producer cannot silently break every downstream consumer. Design events as facts with a stable identifier, an event timestamp, and a versioned payload, and treat breaking changes as new event types.
