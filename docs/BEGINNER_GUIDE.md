# Beginner's Guide to This Codebase

This is a temporary guide for someone reading this project for the first time.
It tells you exactly what to read, in what order, and what to look for in each file.

---

## Step 1 — Read the Docs Folder First (Days 1–3)

Do not open any Go file yet. The `/docs/` folder explains *real* Kafka architecture.
Read them in order. They are short (each under 1,500 words).

| File | What it teaches | Why it matters |
|------|----------------|----------------|
| `docs/00-terminology.md` | Core vocabulary | Definitions for producer, consumer, partition, offset, HW, LEO, ISR |
| `docs/01-wire-protocol.md` | Why Kafka uses binary over HTTP | You'll understand why `internal/protocol/` looks the way it does |
| `docs/02-storage-engine.md` | Append-only logs, sparse indexing | The most important doc — understanding this makes the storage layer obvious |
| `docs/03-topics-and-partitions.md` | Partition model, key hashing | Why there are multiple partition files on disk |
| `docs/04-producer-api.md` | Batching, acks, idempotency | Why `producer_state.go` exists |
| `docs/05-consumer-api.md` | Pull model, long-polling, offsets | Why `handleFetch` sleeps in a loop |
| `docs/06-consumer-groups.md` | Two-phase join, state machine, generation IDs | Why `coordinator/group.go` has 5 states |
| `docs/07-replication.md` | LEO, HW, ISR, leader epoch | Why `partition.go` tracks `replicaLEOs` and `highWatermark` |
| `docs/08-production-hardening.md` | Log compaction, graceful shutdown | Gives context for what we haven't built yet |

---

## Step 2 — Understand the Binary Protocol (Day 4)

Open these three files in order. Don't skip ahead.

### `internal/protocol/types.go`
This is the alphabet of the whole system. Everything is built on these primitives.
Look for:
- `Encoder` — how bytes are written
- `Decoder` — how bytes are read
- `WriteVarint` / `ReadVarint` — Kafka uses variable-length integers to save space
- `WriteString` / `ReadString` — strings are 2-byte-length prefixed

### `internal/protocol/request.go`
Shows the envelope around every request/response:
- Every request: `[apiKey][apiVersion][correlationId][clientId][body]`
- Every response: `[correlationId][body]`
- The correlation ID is how the client matches responses to requests when pipelining

### `internal/protocol/api/api_keys.go`
All 14 API constants and 80+ error codes in one file. Bookmark this — you'll refer
back to it constantly.

---

## Step 3 — Trace a Produce Request End-to-End (Day 5, Morning)

Open these files in order and trace what happens when a producer sends a message.
Add print statements or just read carefully.

```
1. cmd/broker/main.go
   └── What flags does the broker accept?
   └── How does it wire handler → server → signal handler?

2. internal/network/server.go
   └── How does it accept TCP connections?
   └── What goroutine is created per connection?

3. internal/network/connection.go
   └── How does it read a 4-byte length prefix then the body?
   └── How does it call handler.HandleRequest()?

4. internal/broker/handler.go  →  handleProduce()
   └── How does it decode the request?
   └── Where does producer sequence checking happen?  (producerState.CheckAndUpdate)
   └── How does it route to the correct topic + partition?

5. internal/protocol/api/produce.go  →  DecodeProduceRequest()
   └── What fields does a ProduceRequest have?
   └── What is "acks"?

6. internal/topic/manager.go  →  GetTopic()
   └── How are topics stored in memory?
   └── How does it load topics from disk on startup?

7. internal/topic/partition.go  →  Append()
   └── How does it update the leader's own LEO?
   └── How does it advance the HighWatermark?

8. internal/storage/log.go  →  Append()
   └── When does the active segment roll over to a new one?
   └── How is nextOffset tracked?

9. internal/storage/segment.go  →  Append()
   └── Where exactly is data written to disk?
   └── When is the sparse index updated?

10. internal/storage/index.go
    └── What is stored in each index entry?
    └── How is the binary search used on read?
```

---

## Step 4 — Trace a Fetch Request (Day 5, Afternoon)

Now trace the read path. Most of the structures are the same, but focus on:

```
internal/broker/handler.go  →  handleFetch()
   └── Why does it loop?  (long-polling for minBytes)
   └── What is the deadline?
   └── When does it return immediately?

   →  buildFetchResponse()
   └── How does partition.Read() work?
   └── What is returned if the fetchOffset == HighWatermark? (empty slice)

internal/storage/log.go  →  Read()
   └── findSegment() — binary search over segment base offsets
   └── reads from the correct segment

internal/storage/segment.go  →  Read()
   └── Uses index.Lookup() to find the file position
   └── Reads bytes from that position forward
```

---

## Step 5 — Read the Coordinator (Day 6)

Consumer group coordination is the most complex piece. Draw the state machine on paper first.

### `internal/coordinator/group.go`
States: `Empty → PreparingRebalance → CompletingRebalance → Stable → Dead`

Look for:
- `AddMember()` — what triggers a rebalance?
- `RemoveMember()` — what happens when a consumer leaves?
- `UpdateHeartbeat()` — how does the broker know a consumer is still alive?
- `CompleteRebalance()` — what does "stable" mean?
- `GenerationID` — why does this increment? (zombie fencing)

### `internal/coordinator/coordinator.go`
- `GetOrCreateGroup()` — how are groups stored?
- `StartSessionTimeoutChecker()` — background goroutine that removes dead consumers
- `assignPartitions()` — range assignment: how does `[p0,p1,p2]` get split across 2 consumers?

### `internal/broker/offset_manager.go`
- The WAL file format — one JSON line per commit
- `replayWAL()` — how offsets are restored after restart
- `CommitOffset()` — write to WAL first, then update in-memory map

---

## Step 6 — Read the Replication Layer (Day 7)

This is Phase D — the distributed systems core.

### `internal/topic/partition.go`
Read the ISR-related methods:
- `UpdateReplicaLEO()` — called when a follower fetches; advances HW if possible
- `advanceHighWatermarkLocked()` — min(all ISR member LEOs)
- `CheckISRHealth()` — removes lagging replicas from ISR
- `TransferLeadership()` — increments LeaderEpoch, changes LeaderID

### `internal/replication/client.go`
The minimal TCP client. Compare it to `internal/network/connection.go` (the server side).
They use the same framing — 4-byte length prefix.

### `internal/replication/replica_fetcher.go`
- `Start()` — infinite loop calling `fetchOnce()`
- `buildFetchRequest()` — note `replicaID` is set to *our* broker ID, not -1
- `processFetchResponse()` — appends batches, updates our LEO, calls `UpdateReplicaLEO` on partition

### `internal/controller/controller.go`
- `RegisterBroker()` — broker announces itself
- `CheckBrokerHealth()` — heartbeat timeout detection
- `handleBrokerFailureLocked()` — elect new leader from ISR
- `electFromISR()` — picks first live ISR member

---

## Step 7 — Run It Against Real Kafka Tools (Day 7)

```bash
# Build
go build -o bin/broker cmd/broker/main.go

# Start broker
./bin/broker --data-dir ./test-data

# In another terminal — verify protocol negotiation
kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# Create topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3 --replication-factor 1

# Produce
echo "hello" | kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic orders

# Consume
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --from-beginning

# Consumer group
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --group my-group --from-beginning

# Check metrics
curl http://localhost:9093/metrics | grep kafka
```

---

## Step 8 — Understand KRaft (The Final Missing Piece)

Read `docs/09-raft-and-kraft.md` before touching `internal/raft/`.

### `internal/raft/metadata.go`
All the record types that go into the metadata log. Read each struct and ask:
*"When does the controller write one of these?"*

| Record | Trigger |
|--------|---------|
| `BrokerRegistration` | Broker calls `controller.RegisterBroker()` on startup |
| `BrokerFence` | Controller health checker detects missed heartbeats |
| `PartitionRecord` | Topic created via `CreateTopics` API |
| `ISRChange` | `partition.CheckISRHealth()` shrinks ISR; `UpdateReplicaLEO` expands it |
| `LeaderChange` | `handleBrokerFailureLocked()` elects new leader |

### `internal/raft/store.go`
Two things here:
1. `MetadataStore` interface — what the controller needs from the metadata layer
2. `MemoryMetadataStore` — the current non-replicated implementation

The key insight: *the controller never calls `MemoryMetadataStore` directly* — it only calls `MetadataStore` methods. This is the seam where D4 plugs in. When you add `etcd/raft`, you implement `MetadataStore` backed by the Raft log and pass it to `controller.NewControllerWithStore()`.

### How follower replication starts (multi-broker)

```bash
# Broker 0 — leader
./bin/broker --broker-id 0 --addr localhost:9092 --data-dir ./data0

# Broker 1 — follower for orders-0 and orders-1
./bin/broker --broker-id 1 --addr localhost:9093 --data-dir ./data1 \
  --replica-of "orders:0:localhost:9092,orders:1:localhost:9092"
```

Broker 1's startup sequence:
1. `main.go` parses `--replica-of`
2. Calls `handler.StartFollowerReplication("orders", 0, "localhost:9092")`
3. Creates `ReplicaFetcher` → starts `fetcher.Start(ctx)` goroutine
4. Fetcher connects to broker 0, issues Fetch with `ReplicaID=1`
5. Broker 0 calls `partition.UpdateReplicaLEO(1, leo)` → HW advances when broker 1 catches up
6. Producers using `acks=-1` now wait for broker 1 to confirm

Note: Without D4 (KRaft), broker 0 doesn't know broker 1 exists at startup. Topics must be created on broker 0 *before* broker 1 starts. D4 fixes this by giving both brokers a shared view of the cluster.

---

## What to Ask Yourself at Each Step

When reading a file, ask:
1. **What problem does this file solve?** Read the package comment first.
2. **What data structure is at the centre?** Usually a struct with a `sync.Mutex`.
3. **What are the concurrency boundaries?** Where are locks acquired and released?
4. **What is persisted to disk vs kept only in memory?** Critical for restart behaviour.
5. **What would break in a multi-broker setup?** Look for hardcoded broker IDs, in-memory maps that aren't replicated.

---

## Common Confusion Points

| Question | Answer |
|----------|--------|
| Why does `HighWatermark()` exist on both `Log` and `Partition`? | `Log.HighWatermark()` is the leader's LEO (next write position). `Partition.HighWatermark()` is the committed HW (min across ISR). Consumers read up to `Partition.HighWatermark()`. |
| Why is `fetchOffset` set to our LEO in replica fetch? | The follower tells the leader "I have everything up to offset X — send me from X onwards." The leader also uses this to track each follower's LEO. |
| Why does JoinGroup happen twice? | Two-phase: JoinGroup collects all members, elects a leader consumer. SyncGroup distributes the assignment. Splitting into two phases ensures all members start at the same time. |
| What is a generation ID? | A counter incremented on every rebalance. If a consumer sends a heartbeat with an old generation ID, it gets `IllegalGeneration` — it knows a rebalance happened and must rejoin. |
| Why is `ProducerID == -1` special? | It means the producer is not using idempotent mode. Sequence checking is skipped entirely. |
