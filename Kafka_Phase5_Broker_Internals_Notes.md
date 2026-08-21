# Kafka Phase 5 Notes – Broker Internals

## Lesson 1 – How Kafka Stores Data
### Append-Only Log
- Kafka stores messages in an append-only log.
- New records are always appended to the end.
- Existing records are never updated in place.
- This enables extremely fast sequential disk writes.

### Topic → Partition → Log
- Topic is split into partitions.
- Each partition is an ordered, immutable log.
- Every message receives a monotonically increasing offset.

### Why Append-Only?
- Sequential writes are much faster than random writes.
- Simpler recovery after crashes.
- Better throughput.

---

## Lesson 2 – Sparse Index
### Problem
To find Offset 9,500,000 Kafka cannot scan millions of records.

### Solution
Kafka maintains a sparse index.

Example:

Offset -> Position
0 -> 0
1000 -> 1MB
2000 -> 2MB

### Lookup
1. Binary search the sparse index.
2. Jump near the target position.
3. Sequentially scan a small range.

### Benefits
- Tiny index size.
- Fast offset lookup.
- Low memory consumption.

---

## Lesson 3 – Page Cache & Zero-Copy

### Operating System Page Cache
- Recently accessed file data is kept in RAM.
- Managed by the operating system.
- Kafka relies heavily on it.

### First Read
Cache miss:
Disk -> Page Cache -> Consumer

### Second Read
Cache hit:
Page Cache -> Consumer

### Why Not Cache in Java?
- Huge heap requirements.
- GC pressure.
- Duplicate caching.

### Traditional Data Flow

Disk
-> Kernel Buffer
-> Java Heap
-> Kernel Socket Buffer
-> Network

### Zero-Copy

Kafka uses sendfile().

Disk
-> Page Cache
-> Network

### Benefits
- Fewer memory copies.
- Lower CPU usage.
- Higher throughput.
- Lower latency.

---

## Lesson 4 – Log Compaction

### Purpose
Keep only the latest value for each key.

### Example

A=10
A=20
A=30

After compaction:

A=30

### Compaction Rules
- Works only on keyed records.
- Runs eventually, not immediately.
- Latest value per key survives.

### Tombstone Records

Key=A
Value=null

Meaning:
- Key was deleted.

### Why Tombstones?
Kafka is append-only.
It cannot go back and physically remove a record.

### Retention vs Compaction

Retention:
- Deletes by age or size.
- Preserves history until deleted.

Compaction:
- Preserves latest state.
- Removes obsolete versions.

### Use Cases
- User profiles.
- Account balances.
- CDC.
- Kafka Streams state stores.

### Do NOT Use Compaction For
- Audit logs.
- Order history.
- Payment history.
- Event history.

---

## Lesson 5 – Retention Policies

### Why Retention Exists
Without retention disk usage grows forever.

### Kafka Deletes Segments
Kafka does NOT delete individual messages.

Instead:

Delete Segment File

### Time-Based Retention

retention.ms

Example:
7 days

Segments older than 7 days become eligible for deletion.

### Size-Based Retention

retention.bytes

Example:
500GB

Kafka deletes oldest closed segments until usage falls below limit.

### Segment Rotation

segment.bytes
segment.ms

### segment.bytes
Creates a new segment when size limit is reached.

### segment.ms
Creates a new segment when time limit is reached.

Even a small segment is closed when segment.ms expires.

### Important Distinction

segment.*
= creates new segments

retention.*
= deletes old segments

---

## Lesson 6 – Log Cleaner Thread

### Problem
Compaction is expensive.

Kafka cannot compact during every write.

### Solution
Background Log Cleaner Threads.

Producer:
Append only

Cleaner:
Compacts old inactive segments

### Workflow

Old Segment
-> Scan Keys
-> Keep Latest Value
-> Create New Compacted Segment
-> Replace Old Segment

### Example

A=10
B=20
A=30
B=50

Compacted:

A=30
B=50

### Why New Segment?
Kafka avoids editing files in place.

Benefits:
- Simpler.
- Safer.
- Faster.

### Multiple Cleaner Threads

log.cleaner.threads

More threads:
- More partitions cleaned simultaneously.
- Faster compaction.
- Lower backlog.

### Why Producers Are Not Blocked

Producer:
Writes active segment.

Cleaner:
Reads inactive segments.

Minimal interference.

---

# Key Architecture Takeaways

1. Kafka is optimized for sequential I/O.
2. Partitions are append-only logs.
3. Sparse indexes make offset lookup fast.
4. Page cache removes many disk reads.
5. Zero-copy reduces memory copying.
6. Compaction preserves latest state.
7. Retention controls disk usage.
8. Cleaner threads perform background maintenance.
9. Producers stay fast because cleanup is separated from writes.
10. Segments are the fundamental storage unit inside Kafka.
