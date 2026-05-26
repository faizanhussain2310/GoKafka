# Phase 5: Consumer API — Reading Data from Kafka

## Overview

This document explains Kafka's Consumer API — how clients read records, the pull vs push model, long-polling, offset management, and the `__consumer_offsets` topic.

---

## Pull vs Push: The Foundational Choice

### Push Model (e.g., RabbitMQ)

```
Broker → [pushes message] → Consumer A (fast, can handle 1000/s)
Broker → [pushes message] → Consumer B (slow, can handle 10/s)

Problem: Consumer B gets overwhelmed!
Solution: Broker must implement backpressure, flow control, buffering
```

### Pull Model (Kafka)

```
Consumer A → [Fetch from offset 1000] → Broker → [returns 1000 messages]
Consumer B → [Fetch from offset 50] → Broker → [returns 10 messages]

Each consumer controls its own rate!
```

**Why Kafka chose pull:**
1. **Consumer controls rate:** Fast consumers pull aggressively, slow consumers pull leisurely
2. **No backpressure logic:** Broker doesn't track per-consumer state — it has zero knowledge of which consumers exist, whether they're keeping up, or whether they've processed a message. The broker is stateless from the consumer's perspective: it serves log data to whoever asks, like a file server. This means the broker scales to millions of consumers with no added memory or CPU.
3. **Replay is trivial:** Consumer just fetches from an earlier offset — no broker-side state change needed. In RabbitMQ this is impossible (message deleted after ack); in Kafka the data is still on disk at offset 0.
4. **Batching is natural:** Consumer asks for "up to N bytes," gets optimal batch size — one network round-trip can return thousands of records. No RPC overhead per message.

**Backpressure in Kafka (circuit-breaker pattern):**
```
Consumer detects it is overwhelmed:
  → Simply stops calling Fetch (or slows down calls)
  → Processes its in-memory backlog at its own pace
  → Resumes Fetch when ready

No coordination with broker needed.
Records accumulate on disk as "consumer lag" during the pause.
Producer continues writing; the gap between producer's latest offset
and consumer's current offset grows — this is lag, not data loss.

Consumer recovers:
  → Resumes Fetch from last committed offset
  → Catches up at its own pace
```

---

## Why Pull Enables Replay for Free

### With Push (Traditional Queue)

```
Producer → Queue → [push] → Consumer
                      ↓
                   Message deleted

To replay: Need to store messages separately, complex recovery logic
```

### With Pull (Kafka)

```
Producer → Log → [offset 0, 1, 2, 3, 4, 5, ...]

Consumer reads offset 3:
  - Fetch(offset=3) → gets records 3, 4, 5

Consumer wants to replay from start:
  - Fetch(offset=0) → gets records 0, 1, 2, ...

No broker-side state change needed!
```

**Real-world use case:** Stream processor has a bug, produces wrong results. Fix bug, reset consumer to offset 0, replay entire history, regenerate correct results.

**Offset = record position (one-to-one):**
```
Partition 0 log:
  offset 0: {key: "user1", value: "login"}
  offset 1: {key: "user2", value: "purchase"}
  offset 2: {key: "user1", value: "logout"}

"Fetch from offset 2" = fetch starting at the third record (0-indexed)
Offsets are per-partition — partition 0 and partition 1 each have their own
  independent offset sequence starting at 0
```

**Immutability guarantee:** Once written at offset 0, that record cannot be modified or reordered. Each RecordBatch has a CRC32C checksum covering all its bytes — bit rot or corruption is detected immediately on read. The replay guarantee holds because the data is immutable.

---

## The Fetch Request Wire Format

```
[replicaId] (int32: -1 for consumers, broker ID for followers)
[maxWaitMs] (int32: long-poll timeout)
[minBytes] (int32: minimum bytes to accumulate before responding)
[maxBytes] (int32: maximum bytes to return, v3+)
[isolationLevel] (int8: 0=READ_UNCOMMITTED, 1=READ_COMMITTED, v4+)
[topics array]
  [topic name]
  [partitions array]
    [partition index]
    [fetch offset] (int64: where to start reading)
    [partition max bytes] (int32)

Response:
[topics array]
  [topic name]
  [partitions array]
    [partition index]
    [error code]
    [high watermark] (int64)
    [record set] (raw RecordBatch bytes)
```

---

## Long-Polling: Avoiding Busy-Polling Without Adding Latency

### Without Long-Polling (Busy-Poll)

```
Consumer loop:
  1. Fetch(offset=100)
  2. Broker: "No new data" (empty response)
  3. Consumer: sleep(100ms)
  4. Fetch(offset=100)
  5. Broker: "No new data"
  6. ...repeat...

Result: 10 requests/second, all return empty
         High CPU/network overhead, 100ms latency when data arrives
```

### With Long-Polling

```
Consumer: Fetch(offset=100, minBytes=1, maxWaitMs=500)
Broker:
  - Check: partition has data? → return immediately
  - No data? → hold connection open
  - New record arrives at offset 100 → return immediately (<<500ms)
  - OR 500ms passes → return empty

Result: Near-zero latency when data is available
        No busy-polling when idle
```

**Configuration trade-offs:**
```
minBytes=1, maxWaitMs=100
  → Low latency (returns as soon as 1 byte arrives)
  → If 50KB available: returns all 50KB immediately (minBytes is a minimum, not a target)
  → If 0 bytes available: waits up to 100ms, returns empty

minBytes=64KB, maxWaitMs=500
  → Waits until 64KB accumulates OR 500ms passes, whichever comes first
  → If 200KB available immediately: returns up to partitionMaxBytes immediately
  → Fewer large responses → better throughput for batch pipelines
```

### How Long-Polling Works Internally (Scenario: No Data)

```
t=0ms:   Consumer sends Fetch(offset=100, minBytes=1024, maxWaitMs=500)
         Broker: highWatermark=100, 0 bytes available < 1024
         → Parks request: pending_fetch = {partition:0, offset:100, minBytes:1024, deadline:now+500ms}
         → Does NOT write any response bytes yet

t=230ms: Producer writes offsets 100–120 to partition 0 (8KB)
         Broker's write path: updates highWatermark → signals partition notifier (in-process channel)
         Parked fetch goroutine wakes up: 8KB > minBytes(1024) → threshold met
         → Writes Fetch response immediately

t=230ms: Consumer receives response with offsets 100–120 (NOT at t=500ms)
```

**How the broker wakes up — NIC → goroutine path:**
```
NIC receives producer's TCP segment
  → NIC DMA-copies bytes into kernel socket buffer (no CPU yet)
  → NIC raises hardware interrupt → kernel marks socket fd as readable
  → epoll wakes broker's network thread: "fd X has data"
  → Network thread: read() → deserialize Produce request → write to disk
  → Update partition highWatermark in memory
  → Signal in-process partition notifier (Go channel or condvar)
  → Fetch goroutine sleeping in select{} wakes up

NIC never directly notifies the fetch goroutine.
Chain: NIC → kernel epoll → network thread → in-process signal → fetch goroutine
```

**Why long-polling is near-zero CPU when idle:**
```
Busy-poll (no long-polling):
  10 Fetch RPCs/sec × (syscall + serialize + network + deserialize) = CPU work
  Even with zero data, CPU is burning cycles on empty responses

Long-polling:
  Fetch goroutine sleeping in:
    select {
    case <-partitionNotifier:  // wakes when new data arrives
    case <-time.After(500ms):  // wakes when maxWaitMs expires
    }
  Between these lines: goroutine is OFF the CPU entirely
  Go scheduler removes it from the run queue — it doesn't even check it
  2 RPCs/sec instead of 10+ → 5x fewer syscalls, near-zero CPU when idle

The "held connection" is just a TCP socket where the broker hasn't called write() yet.
No special HTTP mechanism — the broker simply defers writing the response until
minBytes is met or maxWaitMs fires.
```

---

## Consumer Offsets: The Evolution

### Pre-0.9: ZooKeeper Path

```
/kafka
  /brokers/ids/1 → {"host": "broker1", "port": 9092}   ← broker registers itself
  /controller    → {"brokerid": 1}                      ← which broker is active controller
  /consumers
    /my-consumer-group
      /offsets
        /my-topic
          /0 → "42"
          /1 → "103"
          /2 → "57"

Every offset commit = 1 write to ZooKeeper
High-throughput consumer: 1000 commits/sec = ZooKeeper overload!
```

**The ZooKeeper problem:**
- Designed for cluster coordination (slow writes, strong consistency)
- NOT designed for high-throughput offset commits
- At LinkedIn scale: millions of commits/sec → ZooKeeper collapsed
- ZooKeeper is a separate cluster (3–5 nodes) — two systems to operate, monitor, upgrade
- Scaling to 200K+ partitions caused "ZooKeeper storm": all brokers racing to read/write ZK
  on failover → ZK overwhelmed → cascading failures across the Kafka cluster
- Controller failover required re-reading ALL metadata from ZooKeeper (could take minutes)

### Post-0.9: `__consumer_offsets` Topic

```
Special internal topic:
  - Name: __consumer_offsets
  - Partitions: 50 (default)
  - Log compacted (only latest offset per key is retained)

Each offset commit = one record:
  Key: (groupId, topic, partition)
  Value: (offset, metadata, timestamp)

Which partition? murmur2(groupId) % 50
```

**Example:**
```
Group "analytics" commits:
  - my-topic partition 0 → offset 42
  - my-topic partition 1 → offset 103

Records written to __consumer_offsets:
  Partition murmur2("analytics") % 50 = 17:
    Key: ("analytics", "my-topic", 0)   ← groupId identifies WHICH group's offset this is
    Value: (42, "", 1672531200000)        Multiple groups can independently track the same topic/partition

    Key: ("analytics", "my-topic", 1)
    Value: (103, "", 1672531201000)

  groupId "billing" → murmur2("billing") % 50 = 31 → different partition, different coordinator
    Key: ("billing", "my-topic", 0) → 9800  ← billing is at offset 9800 for the same partition
```

**Why groupId is part of the key:** Multiple independent consumer groups can all read the same topic. Each needs its own offset tracked separately. Without groupId in the key, groups would overwrite each other's offsets.

**The 50-partition design:** Spreads coordinator load across all brokers. Each broker leads ~(50/N) partitions of `__consumer_offsets` and acts as coordinator for the groups that hash to those partitions. No single "coordinator broker" bottleneck.

**The coordinator:** The broker hosting partition 17 of `__consumer_offsets` becomes the coordinator for group "analytics". It handles:
- Offset commits for this group (writes to `__consumer_offsets`)
- Offset fetches on consumer restart (reads from `__consumer_offsets`)
- Consumer group rebalancing (Phase 6)
- Heartbeat tracking — if consumer misses heartbeat within `session.timeout.ms`, coordinator marks it dead and triggers rebalance

---

## `auto.offset.reset`: The Dangerous Edge Cases

### `latest` (Default)

```
Scenario:
  - Topic "orders" has offsets 0-999
  - New consumer group "billing" starts
  - auto.offset.reset=latest

Result:
  - Consumer starts at offset 1000 (current end of log)
  - Offsets 0-999 are NEVER consumed by this group
  - Historical data is silently missed

Danger: Deploy new consumer, don't realize it's missing historical data
```

### `earliest`

```
Scenario:
  - Topic "logs" retains 7 days of data
  - Consumer "alerts" goes down for 10 days
  - auto.offset.reset=earliest

Result:
  - Committed offset (10 days old) is before retention window
  - Consumer starts at offset 0 (oldest retained = 3 days ago)
  - Replays 7 days of data (potentially TBs!)
  - Missed 3 days of data (days 10-7 before restart)

Danger: Consumer restarts after long downtime, replays huge backlog
```

**Best practice:** Monitor consumer lag, alert if approaching retention window.

**Why alert BEFORE the retention window (not at it):**
```
Topic retention: 7 days
Producer rate: 100MB/min

Consumer service has a bug on Day 3, stops consuming.
Day 7 midnight: broker deletes oldest segments.
Day 8: consumer restarts, tries to fetch from old committed offset.
  Broker: OFFSET_OUT_OF_RANGE — that segment is deleted.
  Consumer must reset to earliest available offset → missed 3 days of data permanently.

Alert threshold: lag > 3 days of data (half the retention window)
  → Team has 4 days to fix before data loss
  → vs. discovering the problem AFTER data is already gone

Second alert: if lag GROWTH RATE > producer rate, consumer will never catch up
  even if absolute lag seems small today.
```

---

## Fetch Response and Zero-Copy

```
Consumer requests partition 0, offset 100:

1. Broker finds segment containing offset 100
2. Uses sparse index to find file position
3. read() segment file from that position
4. Returns RAW RecordBatch bytes (no deserialization!)

Optional: sendfile() directly from disk → socket (zero copy)

Consumer receives RecordBatch bytes:
  - Decompress if needed
  - Deserialize records
  - Process records
```

**Key insight:** The broker is a **byte-forwarding machine**, not a message-processing machine. It doesn't deserialize, doesn't inspect keys/values, just reads bytes from disk and writes bytes to socket.

This is why Kafka brokers are so CPU-efficient — zero per-message CPU overhead.

---

## The Controller and KRaft

### What Is the Controller

The **controller** is one broker elected to manage cluster-level decisions. It is a normal Kafka broker with an extra administrative role.

```
Cluster: Broker 1 (controller), Broker 2, Broker 3

Only the controller does:
  - Leader election: Broker 2 dies → controller picks new leader from ISR
                     for each of Broker 2's partitions → sends LeaderAndIsr
                     request to new leaders
  - Partition assignment: Admin creates topic "orders" → controller assigns
                          which broker leads each partition
  - Broker lifecycle: new broker joins / broker gracefully shuts down /
                      broker crashes → controller reacts to all of these
  - ISR updates: replica falls behind → controller removes it from ISR

Regular brokers do: serve Produce/Fetch, replicate data — no controller needed
```

### ZooKeeper Controller (Pre-KRaft) and Its Problems

```
Old controller election:
  All brokers race to create /controller ephemeral znode in ZooKeeper
  First to succeed = controller
  Others watch /controller — if it disappears, race again

Controller failover problem:
  Controller dies → ZooKeeper detects (session timeout: 6–18 seconds)
  New controller elected → must read ALL metadata from ZooKeeper
  200K partitions = 200K ZooKeeper reads = minutes of unavailability
  During this: cluster partially down for new leader elections
```

### KRaft — Kafka's Own Consensus (Kafka 3.3+)

**Core insight:** Kafka already has a reliable replicated log. Use it for metadata too — eliminate ZooKeeper entirely.

```
Old architecture:
  ZooKeeper cluster (3–5 nodes, separate ops burden)
       ↕ (watches, writes, reads)
  Kafka broker cluster

KRaft architecture:
  Kafka broker cluster — 3–5 nodes also run Raft controller quorum
  No external dependency
```

**The `__cluster_metadata` topic:**
```
All cluster state is stored as records in this special 1-partition topic:
  offset 0: BrokerRegistration {brokerId:1, host:"b1", port:9092}
  offset 1: BrokerRegistration {brokerId:2, host:"b2", port:9092}
  offset 2: TopicRecord {topicId: uuid, name:"orders"}
  offset 3: PartitionRecord {topicId:uuid, partitionId:0, leader:1, isr:[1,2,3]}
  offset 4: PartitionChangeRecord {partitionId:0, leader:2, isr:[2,3]}  ← leader election

Every metadata change = append to this log. The log IS the source of truth.
Every broker subscribes to this log → maintains local in-memory metadata cache.
No round-trip to ZK to ask "who leads partition 7?" — broker already knows.
```

**Raft consensus:**
```
3 controller nodes: one active controller (Raft leader), two followers

Write: Admin creates topic "orders"
  Active controller appends record to __cluster_metadata
  Sends log entry to both followers
  Both acknowledge → quorum (2 of 3) → commit → respond to admin

Active controller dies:
  Followers detect missing heartbeat (~100ms election timeout)
  One follower wins election, becomes new active controller
  New controller already has complete metadata log → NO re-reading anything
  Failover: milliseconds (vs minutes in ZooKeeper era)

Quorum math: tolerate F failures → need 2F+1 controllers
  3 controllers: tolerate 1 failure
  5 controllers: tolerate 2 failures
```

**Deployment modes:**
```
Combined mode (dev/small clusters):
  Every broker also participates in Raft quorum
  Simple, but consensus contends with data I/O on same machine

Isolated mode (production):
  3–5 dedicated controller nodes (no Produce/Fetch, no data)
  N data-only broker nodes (no Raft participation)
  Controllers: small machines, fast consensus
  Data brokers: big disks, high throughput
```

**What KRaft gained:**

| | ZooKeeper | KRaft |
|---|---|---|
| Ops burden | 2 clusters to manage | 1 cluster |
| Controller failover | Minutes | Milliseconds |
| Partition scale | ~200K (ZK storm) | Millions |
| Consistency | Eventual (ZK cache can lag) | Strong (Raft commit = durable) |
| Security | Separate ZK ACLs | Unified Kafka ACLs |

**Timeline:**
```
Kafka 2.8 (2021): KRaft preview
Kafka 3.3 (2022): KRaft production-ready
Kafka 3.5 (2023): ZooKeeper mode deprecated
Kafka 4.0 (2024): ZooKeeper mode removed — KRaft only
```

---

## What We Built in Phase 5

- `protocol/api/fetch.go`: Fetch request/response with long-polling support
- `protocol/api/offset.go`: OffsetCommit, OffsetFetch, FindCoordinator
- `broker/offset_manager.go`: In-memory offset storage
- `broker/handler.go`: Fetch, OffsetCommit, OffsetFetch, FindCoordinator handlers

**Test it:**
```bash
# Start broker
go run cmd/broker/main.go --data-dir ./test-data

# Produce some records
echo "test1" | kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic test

# Consume records
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic test --from-beginning

# Check committed offsets
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group test-group --describe
```

**Next:** Phase 6 adds full consumer group coordination with rebalancing.
