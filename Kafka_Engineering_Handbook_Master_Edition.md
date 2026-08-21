---
title: Kafka Engineering Handbook — Master Edition
scope: Phases 0–14 roadmap with detailed coverage of completed Phase 0–5 concepts
audience: Backend engineers, system-design candidates, Kafka operators
format: Markdown
---


# Kafka Engineering Handbook — Master Edition

A production-oriented study handbook for Kafka architecture, internals, reliability, performance, operations, and system design.

This document is designed to be expanded as the course progresses. It emphasizes mental models, data flow, failure behavior, trade-offs, interview reasoning, and practical engineering decisions.

## How to use this handbook

For every concept, ask:
1. What problem does it solve?
2. Where does the data live?
3. Which thread/process performs the work?
4. What happens when a component crashes?
5. What happens during retry?
6. What is guaranteed and what is not?
7. What is the performance bottleneck?
8. What configuration controls the behavior?

## Core mental model

Kafka is fundamentally a distributed, append-only log system.

Producer → Partition Leader → Replicas → Consumer

The major performance ideas are:
- sequential append
- batching
- compression
- page cache
- zero-copy
- partition-level parallelism

The major reliability ideas are:
- replication
- ISR
- acknowledgements
- idempotence
- transactions
- consumer offsets
- leader epochs
- high watermark

The major scalability idea is:
- split data into partitions and distribute partitions across brokers and consumers.


# Phase 0 — Operating System Foundations

## 0.1 Process

A process is a running program with its own virtual address space and operating-system resources.

Kafka normally runs as a broker process containing many cooperating threads.

## 0.2 Thread

A thread is an execution path inside a process. Threads share process memory but have their own execution state and stack.

Kafka uses specialized threads so network handling, disk/log work, replication, and background maintenance do not all block one another.

## 0.3 Context switching

A CPU switches between runnable threads by saving one execution context and restoring another. Context switching is useful but not free.

Too many threads can increase scheduling overhead and reduce useful CPU time.

## 0.4 CPU scheduling

The operating system decides which runnable thread gets CPU time. Kafka does not directly control every CPU scheduling decision.

## 0.5 Why this matters to Kafka

Kafka's architecture separates work:
- network threads handle socket communication
- request/I/O processing performs broker work
- replica fetchers maintain followers
- log cleaners compact data

This separation prevents slow work from unnecessarily blocking network communication.


# Phase 1 — Kafka Fundamentals

## 1.1 What Kafka is

Kafka is a distributed event streaming platform based around durable, partitioned append-only logs.

A Kafka record normally contains:
- key
- value
- timestamp
- headers
- offset within a partition

## 1.2 Topic

A topic is a logical stream/category of records.

A topic is not one file. It is divided into partitions.

## 1.3 Partition

A partition is an ordered append-only sequence.

Important rule:

> Kafka guarantees ordering within a partition, not across an entire topic.

Partitioning provides horizontal parallelism.

## 1.4 Broker

A broker is a Kafka server.

A broker may host leaders and followers for many partitions.

## 1.5 Cluster

A Kafka cluster is a collection of brokers working together.

Partitions are distributed among brokers to spread:
- storage
- network traffic
- reads
- writes

## 1.6 Producer

The producer sends records to Kafka.

For keyed records, the partition is normally selected using the key's partitioning strategy. This is why using a stable business key can preserve per-entity ordering.

Example:

Customer ID → partition

All events for customer 101 can therefore be kept in one ordered partition.

## 1.7 Consumer

A consumer pulls records from Kafka and tracks its position using offsets.

Kafka uses a pull model rather than continuously pushing arbitrary records to consumers.

## 1.8 Consumer group

A consumer group is a set of consumers cooperating over a topic.

Within one group:
- one partition is assigned to at most one consumer at a time
- multiple partitions can be assigned to one consumer

Across different groups:
- each group has independent offsets
- each group can read the same topic independently

## 1.9 Replication

A partition normally has:
- one leader
- zero or more followers

The leader handles writes. Followers replicate the leader.

Replication protects against broker failure.

## 1.10 ISR

ISR means In-Sync Replicas.

The ISR is the set of replicas currently considered sufficiently caught up according to Kafka's replication rules.

Durability decisions such as `acks=all` depend on the ISR.

## 1.11 End-to-end flow

Producer:
1. create record
2. determine partition
3. place record into producer batch
4. sender sends request

Broker:
1. receive request
2. partition leader appends record
3. followers replicate
4. acknowledgement is returned according to `acks`

Consumer:
1. poll
2. receive records
3. process
4. commit offset


# Phase 2 — Producer Internals

## 2.1 Producer pipeline

A simplified pipeline:

Application Thread
→ Serializer
→ Partitioner
→ RecordAccumulator
→ Sender Thread
→ Broker

The application thread does not normally perform the network request itself for every record.

## 2.2 RecordAccumulator

The producer groups records into batches, commonly organized by topic-partition.

Benefits:
- fewer network requests
- better compression
- better throughput

## 2.3 Batching

Suppose ten small messages are sent separately.

Without batching:
10 network requests.

With batching:
possibly one request containing a batch.

This reduces per-request overhead.

## 2.4 linger.ms

`linger.ms` allows the producer to wait briefly for more records to arrive.

Higher value can produce larger batches but adds potential latency.

Important: a batch can be sent before linger expires if it becomes full or other send conditions trigger.

## 2.5 batch.size

Maximum target size for a producer batch.

It is not a guarantee that every batch will reach that size.

A batch can be smaller.

## 2.6 buffer.memory

Total producer memory available for buffering records.

If memory pressure prevents the producer from accepting more records, the producer can block up to `max.block.ms` before failing the operation.

This creates natural backpressure.

## 2.7 Compression

Common codecs:
- gzip
- snappy
- lz4
- zstd

Compression can reduce:
- network traffic
- disk usage

It costs CPU.

Zstd is often attractive when compression ratio matters; LZ4 is often attractive for speed. Actual choice should be benchmarked against workload.

## 2.8 Producer retries

Transient failures can cause retries.

Without idempotence, retries can produce duplicates.

Therefore retries and delivery semantics must be considered together.

## 2.9 Idempotent producer

Idempotence uses producer identity and sequence information so the broker can recognize duplicate producer sends caused by retries.

Conceptually:

Producer PID + partition + sequence

The broker can reject an already accepted duplicate sequence.

## 2.10 Producer epoch

A producer identity can be associated with an epoch.

A newer producer instance can fence an older producer instance.

This prevents a stale producer from continuing to write as though it were current.

## 2.11 Producer transaction

A transaction groups multiple Kafka writes and can atomically commit them.

Transactions are central to Kafka's exactly-once processing model.

## 2.12 Transaction coordinator

Kafka uses a transaction coordinator for transactional producer state.

Transactional metadata is maintained internally in `__transaction_state`.

The coordinator tracks transaction lifecycle and participant information.


# Phase 3 — Consumer Internals

## 3.1 Pull model

The consumer asks Kafka for records.

Advantages:
- consumer controls pace
- batching is natural
- backpressure is easier
- slow consumers do not require arbitrary broker-side pushing

## 3.2 Fetching

The consumer sends fetch requests containing its current position.

Kafka returns available records subject to fetch limits and isolation rules.

## 3.3 Consumer offsets

A consumer's committed offset represents the position it has recorded for recovery.

A useful mental model:

Processed offsets: 500, 501

Committed offset: 502

After restart, Kafka can resume from 502.

## 3.4 `__consumer_offsets`

Kafka stores committed consumer-group offsets and group-related metadata in the internal `__consumer_offsets` topic.

## 3.5 Group coordinator

The group coordinator manages membership and group state.

Typical responsibilities include:
- member registration
- heartbeats
- detecting failed members
- coordinating rebalance
- offset commit handling

## 3.6 Heartbeats

A consumer periodically sends heartbeats.

If the coordinator determines that a consumer has failed or left the group, its partitions must be reassigned.

## 3.7 Rebalance

A rebalance redistributes partitions among active consumers.

Typical causes:
- new consumer joins
- consumer leaves
- consumer crash
- subscription changes

Rebalances have a cost:
- processing may pause
- partition ownership changes
- caches/state may need adjustment
- latency can increase

## 3.8 Partition-to-consumer rule

If a group has:
6 partitions
3 consumers

a balanced assignment can be approximately:
2 partitions per consumer.

If there are:
3 partitions
6 consumers

only 3 consumers can actively own partitions. The remaining consumers stay idle.

You cannot split one partition between two consumers in the same group at the same time.

## 3.9 Assignment strategies

### Range

Assigns contiguous partition ranges.

### RoundRobin

Distributes partitions cyclically across consumers.

### Sticky

Attempts balanced assignment while minimizing movement.

### Cooperative Sticky

Uses incremental cooperative rebalancing and minimizes unnecessary partition movement.

## 3.10 `commitSync()`

Waits for commit acknowledgement.

Pros:
- easier correctness reasoning
- commit failure is visible immediately

Cons:
- can add latency

## 3.11 `commitAsync()`

Does not block waiting for the acknowledgement in the same way.

Pros:
- lower latency
- useful for throughput

Cons:
- commit ordering/failure handling needs care

## 3.12 At-least-once

Process first, commit later.

Crash before commit:
same message may be processed again.

Result:
possible duplicates, but messages are less likely to be skipped due to premature commits.

## 3.13 At-most-once

Commit before processing.

Crash after commit but before successful processing:
message can be skipped.

Result:
possible loss from the application's processing perspective, but no repeated processing for that committed position.

## 3.14 Idempotent consumer

If duplicate processing is possible, make the side effect safe to repeat.

Examples:
- unique event ID
- database unique constraint
- upsert
- processed-event table
- compare-and-set


# Phase 4 — Transactions and Exactly Once Semantics

## 4.1 The duplicate side-effect problem

Consider:

Kafka message
→ process payment
→ write output
→ commit offset

If the application crashes after the payment succeeds but before the offset commit:

On restart:
same Kafka record is read again.

Payment can be attempted twice.

## 4.2 Kafka transaction

Kafka transactions can atomically commit:
- produced Kafka records
- consumer offsets used as part of a transaction

Conceptually:

Read
→ process
→ produce output
→ commit output + offset together

Either both become committed or both are aborted.

## 4.3 Exactly-once semantics

EOS is not a magical statement that every external system becomes exactly-once.

Kafka can provide atomicity for operations included in Kafka's transaction model.

## 4.4 Kafka-to-Kafka

A classic EOS pipeline:

Input topic
→ consumer
→ processing
→ output topic

The output record and consumed offset can be committed atomically.

## 4.5 Kafka-to-database limitation

If processing also updates MySQL:

Kafka transaction and MySQL transaction are separate transaction systems.

A Kafka rollback does not automatically undo a committed MySQL transaction.

Use patterns such as:
- idempotent database writes
- transactional outbox
- inbox/deduplication
- carefully designed workflow coordination

## 4.6 Key lesson

Exactly-once processing is a system-level property, not simply a producer setting.


# Phase 5 — Broker Internals: Storage

## 5.1 Append-only log

Kafka writes new records by appending.

It does not update old records in place during normal writes.

This makes sequential writing and recovery efficient.

## 5.2 Partition directory

A partition is represented by a sequence of log segments.

Conceptually:

partition-0/
- segment-000000
- segment-000100
- segment-000200

The exact file structure and naming details depend on Kafka version, but the core concept is stable: a partition is split into segments.

## 5.3 Active segment

Only the current active segment receives normal appends.

Older segments become inactive.

Inactive segments are candidates for:
- retention deletion
- compaction

## 5.4 Why segments exist

If an entire partition were one enormous file:
- deletion would be expensive
- recovery would be harder
- compaction would be harder
- file management would be difficult

Segmenting makes lifecycle operations manageable.

## 5.5 Sparse index

Kafka maintains indexes that help locate records.

A sparse offset index maps selected offsets to approximate file positions.

It does not need one index entry per message.

This saves memory and disk.

## 5.6 Lookup

Conceptually:

Requested offset
→ binary search sparse index
→ approximate byte position
→ sequential scan
→ exact record

This combines logarithmic index lookup with efficient sequential reading.

## 5.7 Time index

A time index helps locate records near a timestamp.

Conceptually:

timestamp
→ approximate offset/position
→ scan
→ first suitable record

## 5.8 Page cache

Linux uses RAM to cache recently accessed file pages.

Kafka benefits because its log is backed by ordinary files.

Important distinction:

> Page Cache is an operating-system facility, not a private Kafka cache.

Kafka can therefore use RAM efficiently without maintaining a separate huge application-level cache.

## 5.9 Why Kafka likes page cache

Hot data can be served from RAM.

Cold data comes from disk and can become cached after access.

This also avoids forcing Kafka to manage a large duplicate memory cache.

## 5.10 Zero-copy

A traditional user-space path may involve unnecessary data copying through application memory.

With zero-copy mechanisms such as `sendfile()`, the OS can transfer file-backed data toward the network more efficiently.

Conceptual path:

Disk/Page Cache
→ sendfile()
→ network

The phrase zero-copy means fewer data copies; it does not mean zero CPU work.

## 5.11 5 TB topic and 64 GB RAM

Kafka does not need the entire topic in RAM.

The disk remains the durable store.

RAM acts as a hot-data cache.

If consumers repeatedly read a small hot region, that region is likely to be served efficiently from page cache.


# Phase 5 — Log Compaction

## 5.12 Why compaction exists

Some topics represent current state rather than history.

Example:

A=10
A=20
A=30

For state recovery, only the latest A=30 may matter.

## 5.13 Compaction rule

For a compacted topic, Kafka eventually removes obsolete records for the same key while preserving the latest value.

Before:

A=10
B=20
A=30
B=50
C=70

Eventually:

A=30
B=50
C=70

Compaction is eventual, not immediate.

## 5.14 Tombstone

A record with:

key = A
value = null

is a tombstone.

It means the key has been deleted.

The tombstone allows a consumer rebuilding state to learn that A should no longer exist.

Tombstones themselves can eventually be removed according to tombstone/delete retention behavior.

## 5.15 History vs state

Use retention-oriented event storage when you need complete history:
- payment events
- audit events
- order status history

Use compaction when latest state is the important recovery representation:
- customer profile
- configuration
- latest inventory state
- CDC current row representation

## 5.16 Compaction is not an immediate database-style update

Old records can remain for a while.

Consumers should not assume that a compacted topic instantly contains exactly one physical record per key.

## 5.17 Cleaner

Background cleaner threads perform compaction so normal producer appends do not have to perform expensive cleanup synchronously.


# Phase 5 — Retention Policies

## 5.18 Time retention

`retention.ms` controls how long records are retained by the time-based retention policy.

Important:
retention is implemented at segment granularity, so deletion is not a precise per-message timer.

## 5.19 Size retention

`retention.bytes` limits the retained log size for a partition according to Kafka's retention behavior.

Oldest eligible segments are removed as necessary.

## 5.20 Segment size

`segment.bytes` controls when a segment should roll because it has become large.

It is about segment creation, not the topic's total retention limit.

## 5.21 Segment time

`segment.ms` controls time-based segment rolling.

It is useful for low-volume topics so segments do not remain open for extremely long periods.

## 5.22 Four settings to memorize

- `segment.bytes` → when a segment becomes too large
- `segment.ms` → when a segment becomes too old for rolling
- `retention.bytes` → total retained size policy
- `retention.ms` → retained age policy

## 5.23 Why delete segments?

Deleting individual messages would require expensive file manipulation.

Deleting an entire old segment is much simpler and efficient.

## 5.24 Active segment

Normal retention does not simply delete the currently active segment while it is receiving appends.

Segment rolling is therefore important for making old data eligible for cleanup.


# Phase 5 — Log Cleaner Threads

## 5.25 Why a background cleaner?

Compaction can require significant:
- CPU
- disk I/O
- memory
- index work

Doing it synchronously with every producer write would hurt write latency.

## 5.26 Cleaner model

Producer:
append → append → append

Cleaner:
read old segments → build compacted result → replace cleaned data

The two activities are separated.

## 5.27 New compacted segment

The cleaner should be understood conceptually as producing a cleaned representation rather than deleting records one by one inside an active append path.

This preserves the append-oriented design.

## 5.28 Cleaner capacity

If many compacted partitions are constantly dirty but cleaner capacity is small, obsolete data can accumulate and compaction lag can increase.

Additional cleaner threads can increase parallel cleaning, subject to CPU and disk constraints.

## 5.29 Important trade-off

More cleaner threads are not automatically better.

Too many can:
- compete with producers for disk bandwidth
- consume CPU
- increase I/O contention

Tune based on workload and measurements.


# Phase 5 — Broker Request Processing Pipeline

## 5.30 High-level request path

A simplified broker path is:

Producer
→ TCP socket
→ network processing
→ request queue/channel
→ request handler
→ replica/log subsystem
→ response
→ network processing
→ producer

Exact internal classes and thread names vary by Kafka version.

## 5.31 Network work vs request work

Kafka separates network communication from heavier request processing so a slow operation does not unnecessarily block all socket activity.

## 5.32 Typical producer request

1. Producer sends request.
2. Broker receives bytes.
3. Request is decoded.
4. Request is routed to the appropriate handler.
5. Partition/replica logic validates and processes it.
6. Record is appended.
7. Replication/ack conditions are evaluated.
8. Response is generated.
9. Network layer sends response.

## 5.33 Why queues matter

Queues decouple producers of work from consumers of work.

If request arrival briefly exceeds processing capacity, work can wait rather than forcing network threads to perform all expensive processing themselves.

Sustained overload eventually creates queue growth and latency, so queues are not unlimited capacity.


# Phase 5 — Controller and Metadata

## 5.34 Controller role

Kafka has a controller subsystem responsible for cluster metadata and control-plane operations.

Depending on Kafka version and deployment mode, controller architecture differs. Modern Kafka uses KRaft rather than ZooKeeper.

## 5.35 Metadata includes

Conceptually:
- brokers
- topics
- partitions
- leaders
- replicas
- configurations
- cluster state

## 5.36 Data plane vs control plane

Data plane:
actual record reads/writes.

Control plane:
metadata, leadership, membership, assignments, and cluster state.

This separation is useful when reasoning about failures.

## 5.37 KRaft

KRaft uses a Kafka-based metadata quorum rather than ZooKeeper.

The controller quorum maintains cluster metadata through a replicated metadata log.

The detailed KRaft architecture is covered in the later dedicated KRaft phase.


# Phase 5 — ISR, Leader Election, High Watermark and Epochs

## 5.38 ISR

ISR is the set of replicas currently considered in sync.

If a follower falls too far behind, it can leave the ISR.

When it catches up sufficiently, it can rejoin.

## 5.39 Leader

For each partition, one replica is the leader.

Clients normally interact with the leader for normal partition reads/writes according to the configured protocol and client behavior.

## 5.40 Leader failure

If a partition leader fails, Kafka must select another eligible replica.

The objective is to preserve durability and consistency.

## 5.41 Why ISR matters in leader election

Choosing a replica that is not sufficiently caught up can cause records that existed only on the old leader to disappear.

Therefore Kafka prefers an eligible in-sync replica.

## 5.42 Unclean leader election

An unclean election can choose a replica outside the ISR when no clean ISR leader is available, depending on configuration.

Trade-off:
- availability may improve
- data loss risk increases

## 5.43 High Watermark

The high watermark represents a replication safety boundary.

A simplified mental model:

Records below the high watermark are considered sufficiently replicated for consumer visibility under normal semantics.

It prevents consumers from seeing data that could be lost if the current leader fails and leadership moves to a replica that did not contain that uncommitted tail.

## 5.44 Leader epoch

A leader epoch identifies a generation of leadership for a partition.

When leadership changes, the epoch advances.

This helps Kafka distinguish records and requests associated with older leadership generations and prevents stale leaders from acting as if they were still authoritative.

## 5.45 Replica fetcher

Followers generally fetch data from leaders.

Conceptually:

Follower
→ Fetch request
→ Leader
→ Records
→ Follower log

This is another important use of the pull model.


# Phase 6 — Performance Engineering Preview

This phase will cover:

## Throughput vs latency

Throughput:
records/second or bytes/second.

Latency:
time from operation initiation to completion.

Optimizing one can hurt the other.

## Producer tuning

Important dimensions:
- batch size
- linger
- compression
- acks
- in-flight requests
- producer memory

## Consumer tuning

Important dimensions:
- fetch size
- poll size
- processing time
- parallelism
- commit frequency

## Broker tuning

Important dimensions:
- disk bandwidth
- network bandwidth
- page cache
- request threads
- cleaner threads
- replication traffic

## Capacity planning

Estimate:
- incoming bytes/sec
- replication multiplier
- retention period
- partition count
- consumer throughput
- peak traffic
- failure headroom


# Phase 7 — Reliability and Fault Tolerance Preview

Topics:
- replication failure
- ISR shrink/expand
- unclean leader election
- broker crash
- network partition
- rack awareness
- multi-zone deployment
- disaster recovery
- MirrorMaker 2
- multi-datacenter architecture

Core principle:

> High availability requires both replication and careful failure-domain placement.

Three replicas on the same physical failure domain do not provide the same protection as replicas spread across independent failure domains.


# Phase 8 — Kafka Streams Preview

Kafka Streams provides a library for building stream-processing applications.

Core concepts:
- KStream
- KTable
- GlobalKTable
- state stores
- RocksDB-backed state
- repartition topics
- windowing
- joins
- aggregations
- exactly-once processing
- state recovery

Important mental model:

Input topic
→ stream processing
→ local state
→ changelog/recovery
→ output topic


# Phase 9 — Kafka Connect Preview

Kafka Connect standardizes integration between Kafka and external systems.

Source connector:
External system → Kafka

Sink connector:
Kafka → External system

Important concepts:
- workers
- tasks
- converters
- transforms
- distributed mode
- connector offsets
- fault tolerance
- scaling


# Phase 10 — KRaft Preview

Modern Kafka uses KRaft instead of ZooKeeper.

Key concepts:
- controller quorum
- metadata log
- metadata replication
- controller leadership
- broker/controller roles
- quorum availability
- metadata snapshots

The most important distinction:

ZooKeeper was an external coordination system.

KRaft brings Kafka's metadata quorum into Kafka's own architecture.


# Phase 11 — Security Preview

Topics:
- TLS/SSL encryption
- SASL authentication
- SCRAM
- OAuth
- ACLs
- authorization
- secrets management
- certificate rotation

Security should be considered in layers:

Network encryption
→ authentication
→ authorization
→ secret protection
→ audit/monitoring


# Phase 12 — Monitoring and Operations Preview

Important production signals:
- consumer lag
- request latency
- request queue time
- bytes in/out
- records in/out
- under-replicated partitions
- offline partitions
- ISR changes
- disk usage
- disk latency
- CPU
- JVM/GC
- network saturation

Operational practices:
- rolling upgrades
- capacity planning
- partition balancing
- alerting
- backup/DR strategy
- failure testing


# Phase 13 — Kafka System Design

## Outbox Pattern

Application transaction:
Database update + outbox event

A separate process publishes outbox events to Kafka.

Useful when a database transaction must stay atomic with event creation.

## Inbox Pattern

Consumer records processed event IDs so duplicate delivery does not repeat the side effect.

## Saga

A distributed business workflow is split into local transactions with compensating actions.

## CQRS

Separate write model from read model.

Kafka can distribute events between models.

## Event Sourcing

The event log becomes the source of truth for state reconstruction.

Important distinction:

Event sourcing requires history, so blindly enabling compaction on the only event-history topic is dangerous.

## Retry and DLQ

Failed messages can be:
- retried
- delayed
- sent to a dead-letter topic

Retry design must consider ordering and poison messages.

## Idempotent consumer

Design the side effect so processing the same event twice produces the same final business result.

## Payment system

Typical flow:

Payment request
→ Kafka
→ payment processor
→ idempotency check
→ payment provider
→ status event
→ downstream consumers

Never assume Kafka EOS alone makes an external payment provider exactly-once.


# Phase 14 — Kafka Source Code Reading Plan

Important areas for future source-code study:

Producer:
- KafkaProducer
- RecordAccumulator
- Sender

Consumer:
- KafkaConsumer
- fetcher components
- group coordination

Broker:
- SocketServer
- RequestChannel
- ReplicaManager
- LogManager
- Log
- LogSegment

Transactions:
- transaction coordinator components

Group management:
- group coordinator components

Controller:
- KRaft controller and metadata components

The goal is not memorizing source code. The goal is mapping implementation classes back to the architecture learned in earlier phases.


# Failure Scenarios — Master Reference

## Producer crash before acknowledgement

The producer may retry.

Without idempotence:
duplicate risk.

With idempotence:
Kafka can deduplicate retry sequences.

## Consumer crash before commit

Message can be processed again.

This is normal at-least-once behavior.

Use idempotent side effects if duplicates are unacceptable.

## Consumer crash after commit but before processing

If offset was committed too early, processing may be skipped.

This is the core danger of at-most-once style processing.

## Broker leader crash

Kafka selects an eligible replacement leader.

ISR and leader-election rules determine what is safe.

## Follower falls behind

It can leave ISR.

Replication health decreases.

## All ISR replicas unavailable

Availability may be lost for the partition unless an unclean election policy permits using an out-of-sync replica, with possible data loss.

## Network partition

A node may be alive but unable to communicate.

Kafka must avoid allowing conflicting leaders to write.

Leader epochs and controller metadata help maintain authority.

## Disk full

A broker can become unable to append.

This is why retention, disk monitoring, and capacity headroom are critical.

## Cleaner overload

Compaction falls behind.

Disk usage can grow because obsolete records remain longer.

Adding cleaner capacity may help, but only if disk/CPU resources can support it.


# Interview Cheat Sheet

### Why partitions?

Parallelism and horizontal scalability.

### Why ordering only within partition?

A total global order across many distributed partitions would limit scalability.

### Why replication?

Fault tolerance and durability.

### Why ISR?

To identify replicas sufficiently caught up for safe replication and leadership decisions.

### Why batching?

Fewer requests and better compression efficiency.

### Why compression?

Less network and disk I/O at the cost of CPU.

### Why page cache?

Fast reads without maintaining a separate huge application cache.

### Why zero-copy?

Reduce unnecessary memory copying between kernel and user space.

### Why compaction?

Preserve latest state per key.

### Why retention?

Bound disk usage while preserving history for a configured period/size.

### Why segments?

Efficient deletion, indexing, recovery, and compaction.

### Why consumer groups?

Parallel processing while maintaining one consumer owner per partition within a group.

### Why rebalancing?

Redistribute partitions when group membership changes.

### Why idempotence?

Prevent retry-induced duplicate writes.

### Why transactions?

Atomically commit related Kafka operations.

### Why EOS is not universal?

External systems have their own transaction boundaries.

### Why leader epochs?

Prevent stale leaders from behaving as current leaders after failover.

### Why high watermark?

Prevent consumers from seeing data that is not safely replicated.


# Production Design Rules

1. Choose partition keys based on ordering requirements and load distribution.
2. Do not use a hot key if it funnels huge traffic into one partition.
3. Size partitions based on throughput, storage, recovery time, and operational limits.
4. Replicate across independent failure domains.
5. Use idempotence when retries can create harmful duplicates.
6. Use transactions when Kafka-to-Kafka atomic processing is required.
7. Never assume Kafka EOS automatically covers a database or third-party API.
8. Commit consumer offsets only according to the desired delivery semantics.
9. Monitor consumer lag and replication health.
10. Treat disk and network bandwidth as first-class capacity constraints.
11. Do not confuse segment settings with retention settings.
12. Use compaction only when latest-key state is the desired representation.
13. Keep complete event history in a retention-oriented event topic when audit/history matters.
14. Make external side effects idempotent.
15. Test broker, consumer, and network failures instead of assuming failover works.


# Learning Roadmap — Remaining Deep Lessons

The next detailed lessons should continue in this order:

## Phase 5 completion
1. Broker startup
2. Request processing pipeline
3. Network threads vs request/I/O processing
4. Controller and metadata
5. ISR internals
6. Leader election
7. High watermark
8. Leader epoch
9. Replica fetcher

## Phase 6
1. Throughput vs latency
2. Producer tuning
3. Consumer tuning
4. Broker tuning
5. Socket buffers
6. Compression benchmarking
7. Large messages
8. Page cache
9. JVM/GC
10. Benchmarking
11. Capacity planning

## Phase 7
Reliability, failure domains, disaster recovery, MirrorMaker 2, and multi-region design.

## Phase 8
Kafka Streams and stateful stream processing.

## Phase 9
Kafka Connect and external-system integration.

## Phase 10
KRaft internals.

## Phase 11
Security.

## Phase 12
Monitoring and operations.

## Phase 13
Production system-design patterns and case studies.

## Phase 14
Kafka source-code walkthroughs.


# Final Mental Model

When debugging or designing Kafka, trace the system in this order:

### 1. Producer

Is the record:
- serialized correctly?
- assigned to the intended partition?
- buffered?
- batched?
- compressed?
- retried?

### 2. Broker

Did the partition leader receive it?

Was it appended?

What do `acks` require?

Did followers replicate it?

Is it inside the safe replication boundary?

### 3. Storage

Which segment contains it?

Can the index locate it?

Is it likely in page cache?

Can zero-copy serve it efficiently?

Will retention or compaction eventually affect it?

### 4. Consumer

Which group owns the partition?

What offset is being fetched?

What offset is committed?

What happens if processing crashes?

### 5. External side effect

Did the database/API operation succeed?

Was the Kafka offset committed?

Can a retry repeat the side effect?

### The most important distinction

Kafka provides a durable distributed log.

Your application provides the business semantics.

Kafka can help you build:
- at-least-once processing
- idempotent writes
- transactional Kafka-to-Kafka processing
- exactly-once stream processing

But business correctness still requires deliberate design around databases, APIs, payments, retries, and failures.
