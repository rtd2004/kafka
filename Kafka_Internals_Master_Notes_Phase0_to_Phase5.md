
# Kafka Internals Master Notes (Phases 0–5)

> Comprehensive notes based on our complete learning journey.

## Table of Contents

1. Phase 0 – Operating System Foundations
2. Phase 1 – Kafka Fundamentals
3. Phase 2 – Producer Internals
4. Phase 3 – Consumer Internals
5. Phase 4 – Transactions & Exactly Once Semantics
6. Phase 5 – Kafka Broker Internals

---

# Phase 0 – Operating System Foundations

## Lesson 1 – Hardware vs Software vs Operating System

### Hardware
Physical components:
- CPU
- RAM
- SSD/HDD
- Network Card

### Software
Programs that use hardware:
- Chrome
- Kafka Broker
- MySQL

### Operating System Responsibilities
- Process management
- Thread scheduling
- Memory management
- File system
- Networking

### Kafka Connection
Kafka relies heavily on Linux:
- Page Cache
- TCP sockets
- sendfile()
- Scheduler

---

## Lesson 2 – Process vs Thread

### Program
Static executable.

### Process
Running instance with its own memory.

### Thread
Smallest execution unit inside a process.

### Why Kafka Uses Threads

Broker Process contains multiple threads:
- Network Threads
- I/O Threads
- Replica Fetcher Threads
- Log Cleaner Threads

---

## Lesson 3 – Context Switching

CPU saves one thread's state and loads another.

### State Saved
- Registers
- Stack pointer
- Program counter

### Cost
Too many threads increase switching overhead.

---

## Lesson 4 – CPU Scheduling

Scheduler decides CPU allocation.

### Round Robin
Each thread gets a time slice.

### Kafka
OS schedules Kafka threads.

---

## Lesson 5 – Why Threads Matter

Different Kafka components run independently.

---

# Phase 1 – Kafka Fundamentals

## Kafka Overview

Kafka is a distributed event streaming platform.

### Core Components

- Producer
- Broker
- Consumer
- Topic
- Partition
- Consumer Group

---

## Topic

Logical category of messages.

Examples:
- orders
- payments
- notifications

---

## Partition

Each topic is divided into partitions.

Properties:
- Ordering guaranteed inside a partition.
- Parallelism across partitions.

---

## Broker

Kafka server storing partitions.

Cluster contains multiple brokers.

---

## Replication

Leader + Followers.

### Leader
Handles reads/writes.

### Followers
Replicate leader data.

---

## ISR (In-Sync Replica)

Replicas fully caught up with leader.

Used for durability.

---

## Message Flow

Producer → Broker Leader → Followers → Consumer

---

# Phase 2 – Producer Internals

## Producer Architecture

Application Thread sends records.

Background Sender Thread communicates with broker.

---

## RecordAccumulator

Memory buffer grouped by Topic + Partition.

Purpose:
- batching
- fewer network calls

---

## Sender Thread

Reads accumulator and sends batches.

Independent from application thread.

---

## linger.ms

Wait time before sending incomplete batch.

Higher value:
- bigger batches
- lower requests
- slightly higher latency

---

## batch.size

Maximum batch size in bytes.

Batch sent when:
- full
- linger expires

---

## buffer.memory

Maximum producer memory.

If full:
Producer blocks until memory frees or block.ms expires.

---

## Compression

Algorithms:
- GZIP
- Snappy
- LZ4
- Zstd

Benefits:
- lower network bandwidth
- less disk usage

Tradeoff:
CPU usage.

---

## Idempotent Producer

Problem:
Retries may duplicate messages.

Solution:
Producer ID + Sequence Number.

Broker stores latest sequence for each producer.

Duplicate retry discarded.

---

## Producer Epoch

Version number for producer instance.

Protects against zombie producers after restart.

---

## Transactions

Atomic writes across partitions/topics.

Transaction Coordinator manages state.

Internal Topic:
__transaction_state

---

# Phase 3 – Consumer Internals

## Pull Model

Consumer requests data.

Advantages:
- backpressure
- batching
- consumer-controlled speed

---

## Consumer Group

Consumers cooperate.

Each partition belongs to exactly one consumer inside a group.

Different groups receive independent copies.

---

## Group Coordinator

Broker managing:
- membership
- heartbeats
- rebalancing
- partition assignment

Metadata stored inside:
__consumer_offsets

---

## Heartbeats

Consumers periodically notify coordinator.

Missing heartbeat → consumer considered dead.

---

## Rebalancing

Triggered by:
- consumer joins
- consumer leaves
- crash

Steps:
1. Pause processing.
2. Reassign partitions.
3. Resume.

---

## Partition Assignors

### Range
Consecutive partition ranges.

### RoundRobin
Even distribution.

### Sticky
Moves minimum partitions.

### Cooperative Sticky
Incremental rebalance.

Best modern production strategy.

---

## Offset

Kafka stores **next offset to read**.

Example:

Processed:
10,11,12

Committed Offset = 13

---

## commitSync()

Waits for broker acknowledgement.

Reliable.

Higher latency.

---

## commitAsync()

Non-blocking.

Higher throughput.

Requires callback handling.

---

## Auto Commit

Danger:
Offsets committed before processing finishes.

Crash can lose messages.

---

## Manual Commit

Commit after successful processing.

Crash before commit → duplicates.

No message loss.

---

# Phase 4 – Transactions & Exactly Once Semantics

## Read-Process-Write Problem

Read message.

Write output.

Commit offset.

Crash between write and offset causes duplicates.

---

## Exactly Once Semantics

Transaction includes:
- output records
- offset commit

Commit together or rollback together.

---

## Transaction Coordinator

Coordinates producer transaction.

Offsets become part of transaction.

---

## EOS Guarantees

Output visible only after transaction commit.

Offset committed atomically.

---

## Limitations

Kafka → Kafka supported.

Kafka → Database requires:
- Outbox Pattern
- Inbox Pattern
- Idempotent writes

---

# Phase 5 – Kafka Broker Internals

## Append Only Log

Kafka never updates existing messages.

Always appends new records.

Benefits:
- sequential disk writes
- immutability
- throughput

---

## Sequential vs Random Writes

Sequential writes avoid disk seek overhead.

Still beneficial on SSD.

---

## Log Segments

Partition consists of multiple files.

Example:

000000.log

000001.log

000002.log

Only latest is active.

---

## Active Segment

Receives producer writes.

Inactive segments become eligible for retention/compaction.

---

## Sparse Index

Files:

000000.log

000000.index

000000.timeindex

Index stores:

Offset → Byte Position

Sparse entries reduce index size.

---

## Binary Search

Consumer lookup:

1. Binary search index.
2. Jump to byte position.
3. Sequential scan remaining records.

Complexity:
O(log n) + small scan.

---

## Time Index

Timestamp → Byte Position.

Supports offset lookup by timestamp.

---

## Page Cache

OS caches recently read log pages.

Cache hit:
RAM → Network.

Cache miss:
Disk → Page Cache → Network.

---

## Zero Copy

Traditional:

Disk → Kernel → JVM → Kernel → NIC

Zero Copy:

Disk/Page Cache → sendfile() → NIC

Benefits:
- lower CPU
- fewer memory copies
- higher throughput

---

## Log Compaction

Keeps latest value for each key.

Works only on keyed messages.

Used for:
- Kafka Streams
- CDC
- state recovery

---

## Tombstones

Key with null value.

Represents deletion.

Removed after delete retention.

---

## Retention

Time:
retention.ms

Size:
retention.bytes

Deletes entire segments.

---

## Segment Rotation

segment.bytes

segment.ms

Create new segment based on size or time.

---

## Log Cleaner Thread

Background compaction.

Producer never waits.

Creates new compacted segments.

Swaps old segments after completion.

Multiple cleaner threads improve compaction throughput.

---

# Important Kafka Internal Topics

| Internal Topic | Purpose |
|----------------|---------|
| __consumer_offsets | Consumer offsets & group metadata |
| __transaction_state | Transaction metadata |

---

# Important Kafka Threads

| Thread | Responsibility |
|---------|----------------|
| Sender Thread | Send producer batches |
| Network Thread | Handle socket requests |
| I/O Thread | Read/write logs |
| Replica Fetcher | Followers fetch leader data |
| Log Cleaner Thread | Background compaction |

---

# Important Configurations

| Config | Purpose |
|--------|---------|
| linger.ms | Batch wait time |
| batch.size | Batch size |
| buffer.memory | Producer memory |
| enable.idempotence | Enable idempotent producer |
| retention.ms | Time retention |
| retention.bytes | Size retention |
| segment.bytes | Segment size |
| segment.ms | Segment rotation time |
| cleanup.policy | delete / compact |

---

# Golden Interview Concepts

1. Kafka commits the next offset to read.
2. One partition belongs to one consumer inside a group.
3. Producers append; Log Cleaner compacts.
4. Kafka deletes segments, not messages.
5. Page Cache belongs to Linux, not Kafka.
6. Zero Copy removes JVM memory copying.
7. Idempotence prevents duplicate writes from retries.
8. EOS guarantees atomic output + offset commit.
9. Retention preserves history; Compaction preserves latest state.
10. Sticky assignor minimizes partition movement during rebalance.
