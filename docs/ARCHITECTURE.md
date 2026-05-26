# Architecture

## Layer Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│         Client (official Kafka CLI / any Kafka SDK)             │
│                      TCP port 9092                              │
└────────────────────────────┬────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────┐
│                   internal/network/                             │
│  server.go     — TCP accept loop, goroutine-per-connection      │
│  connection.go — frame read (4-byte length prefix), write resp  │
│  handler.go    — RequestHandler interface                       │
└────────────────────────────┬────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────┐
│                   internal/protocol/                            │
│  types.go      — binary encoder/decoder (varint, varlong,       │
│                  nullable strings, byte arrays)                 │
│  request.go    — request/response headers + correlation IDs     │
│  api/          — 14 Kafka API implementations                   │
│    api_keys.go — API constants + 80+ error codes               │
│    produce.go  — Produce (API 0)                                │
│    fetch.go    — Fetch (API 1) with MaxWaitMs / MinBytes        │
│    offset.go   — OffsetCommit/Fetch/FindCoordinator (8,9,10)   │
│    group.go    — JoinGroup/SyncGroup/Heartbeat/Leave (11-14)    │
│    metadata.go — Metadata (API 3)                               │
│    versions.go — ApiVersions (API 18)                           │
└────────────────────────────┬────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────┐
│                   internal/broker/                              │
│  handler.go        — central request router for all 14 APIs     │
│  offset_manager.go — consumer offset storage (WAL-backed)       │
│  producer_state.go — producer idempotency / sequence tracking   │
└──────────────┬─────────────────────────────┬────────────────────┘
               │                             │
┌──────────────▼──────────┐   ┌─────────────▼──────────────────┐
│   internal/topic/       │   │   internal/coordinator/        │
│  manager.go             │   │  coordinator.go                 │
│    — topic CRUD         │   │    — manages all groups         │
│    — JSON persistence   │   │    — session timeout checker    │
│  topic.go               │   │  group.go                       │
│    — multi-partition    │   │    — 5-state machine:           │
│    — FNV key hashing    │   │      Empty → PreparingRebalance │
│  partition.go           │   │      → CompletingRebalance      │
│    — wraps storage.Log  │   │      → Stable → Dead            │
│    — ISR tracking       │   │    — generation-based fencing   │
│    — HW advancement     │   └────────────────────────────────┘
│    — LEO per replica    │
└──────────────┬──────────┘
               │
┌──────────────▼──────────────────────────────────────────────────┐
│                   internal/storage/                             │
│  log.go      — partition log: rolling segments, retention       │
│  segment.go  — single segment: .log + .index + .timeindex       │
│  index.go    — sparse offset index (O(log n) binary search)     │
│  record.go   — RecordBatch format (magic byte 2, CRC32C)        │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│               Replication Layer (Phase D — wired)               │
│  internal/replication/                                          │
│    client.go          — minimal Kafka TCP client (framing)      │
│    replica_fetcher.go — follower fetch loop; issues Fetch       │
│                         requests to leader with ReplicaID set   │
│                         started via handler.StartFollowerReplication()│
│  internal/controller/                                           │
│    controller.go      — broker registry, heartbeat tracking,    │
│                         leader election from ISR on failure;    │
│                         started in NewHandler(), wired to       │
│                         topic creation and broker lifecycle     │
│  internal/raft/                                                 │
│    metadata.go        — KRaft metadata log record type defs     │
│    store.go           — MetadataStore interface +               │
│                         MemoryMetadataStore (in-process today;  │
│                         replaced by RaftMetadataStore in D4)    │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│               Supporting Packages                               │
│  pkg/config/config.go   — Viper-based YAML configuration        │
│  pkg/metrics/metrics.go — Prometheus counters (wired in broker) │
│  cmd/broker/main.go     — startup, flags, metrics HTTP server,  │
│                           --replica-of flag for follower mode   │
│  cmd/kafkactl/main.go   — admin CLI tool                        │
└─────────────────────────────────────────────────────────────────┘
```

---

## Data Flow: Produce Request

```
Client
  │ Produce(topic="orders", partition=0, records=[...])
  ▼
network/connection.go    reads 4-byte frame → calls handler.HandleRequest()
  ▼
broker/handler.go        handleProduce()
  │  1. DecodeProduceRequest()
  │  2. producerState.CheckAndUpdate()  ← sequence dedup (A4)
  │  3. topicManager.GetTopic("orders")
  │  4. topic.GetPartition(0)
  │  5. partition.Append(batch)
  │       └─ storage/log.go Append()
  │              └─ activeSegment.Append(batch)
  │                    writes to .log file
  │                    updates .index (sparse, every ~4KB)
  │  6. metrics.MessagesInPerSec.Add()  ← B1
  │  7. encodes ProduceResponse
  ▼
network/connection.go    writes framed response to client
```

## Data Flow: Fetch Request (with long-polling)

```
Client
  │ Fetch(topic="orders", partition=0, fetchOffset=42,
  │       minBytes=1, maxWaitMs=500)
  ▼
broker/handler.go  handleFetch()
  │  deadline = now + 500ms
  │  loop:
  │    buildFetchResponse() → reads batches from storage
  │    if totalBytes >= minBytes OR deadline passed → return
  │    else sleep 10ms, retry
  │  buildFetchResponse():
  │    partition.Read(42, maxBytes)
  │      └─ storage/log.go findSegment(42) [binary search]
  │             └─ segment.Read(42, maxBytes)
  │                    index.Lookup(42) → file position
  │                    reads .log bytes from position
  │    encodes FetchResponse with HighWatermark
  ▼
Client receives records (or empty response after deadline)
```

## Data Flow: Replication (Phase D)

```
Leader Broker (broker 0)                  Follower Broker (broker 1)
                                          replication/replica_fetcher.go
                                            │
                                            │  Fetch(replicaID=1,
                                            │    topic=orders, partition=0,
                                            │    fetchOffset=<our LEO>)
                                            ▼
network/connection.go ◄───────────────── TCP connection
  ▼
broker/handler.go  handleFetch()
  partition.UpdateReplicaLEO(replicaID=1, leo=42)
    ├─ records follower's LEO
    ├─ advances HighWatermark = min(all ISR LEOs)
    └─ re-adds to ISR if previously removed
  returns batches since follower's LEO ──────────────────────────►
                                          follower appends to local log
                                          state.FetchOffset = new LEO
```

## Implemented APIs

| API Key | Name | Purpose |
|---------|------|---------|
| 0 | Produce | Write record batches; idempotency enforced |
| 1 | Fetch | Read records; long-polling with minBytes/maxWaitMs |
| 2 | ListOffsets | Earliest / latest offsets |
| 3 | Metadata | Cluster topology: brokers, topics, partitions, leaders |
| 8 | OffsetCommit | Persist consumer position (WAL-backed) |
| 9 | OffsetFetch | Read committed consumer position |
| 10 | FindCoordinator | Route to group coordinator |
| 11 | JoinGroup | Join consumer group; triggers rebalance |
| 12 | Heartbeat | Keep group membership alive |
| 13 | LeaveGroup | Leave consumer group |
| 14 | SyncGroup | Receive partition assignment after rebalance |
| 18 | ApiVersions | Protocol version negotiation |
| 19 | CreateTopics | Create topic; persisted to topics.json |
| 20 | DeleteTopics | Delete topic; persisted to topics.json |

## Persistence

| What | How | Where |
|------|-----|-------|
| Record data | Append-only segment files | `data-dir/<topic>-<partition>/` |
| Offset index | Sparse binary file (8 bytes/entry) | `*.index` alongside `*.log` |
| Topic metadata | Atomic JSON write | `data-dir/topics.json` |
| Consumer offsets | Append-only WAL (JSON lines) | `data-dir/consumer-offsets.wal` |

## Key Design Decisions

**Sparse indexing** — Not every offset gets an index entry. The broker indexes one entry per ~4KB of segment data. On lookup, binary search finds the closest entry ≤ target, then the segment file is scanned forward linearly. Tradeoff: small index files vs. a tiny scan on read.

**High Watermark** — Consumers only see records below the HW. The HW is the minimum LEO across all in-sync replicas. In single-broker mode (ISR = [leader]), HW == LEO, so records are visible immediately. In multi-broker mode, HW advances only when followers confirm receipt.

**ISR shrink/expand** — A replica is removed from ISR if it hasn't fetched within `replicaMaxLagMs` (10s default). It rejoins when its LEO catches up to the leader's LEO. The `partition.CheckISRHealth()` method is called by a background goroutine.

**Producer idempotency** — `ProducerStateManager` tracks `(ProducerID, ProducerEpoch) → lastSequence`. Duplicate batches (retries) return `DuplicateSequenceNumber`. Gaps return `OutOfOrderSequenceNumber`. Producers with `ProducerID == -1` bypass the check (non-idempotent mode).

**Consumer group state machine** — Groups transition: `Empty → PreparingRebalance → CompletingRebalance → Stable → Dead`. The two-phase join (JoinGroup → SyncGroup) ensures all members get a consistent view of the partition assignment before any consumer starts reading.

**Controller** — Wired into `NewHandler()`. Registers self on startup, starts the heartbeat checker, assigns partitions when topics are created. On broker failure, elects a new leader from ISR survivors. Currently uses `raft.MemoryMetadataStore` (in-memory). In D4 this is replaced by `RaftMetadataStore` backed by the `etcd/raft` library — see `docs/09-raft-and-kraft.md`.

**Multi-broker wiring** — A follower broker starts with `--replica-of "topic:partition:leaderHost:leaderPort"`. This calls `handler.StartFollowerReplication()` which creates a `ReplicaFetcher` goroutine. The fetcher issues Fetch requests to the leader with `ReplicaID` set to the follower's broker ID. The leader calls `partition.UpdateReplicaLEO()` on each fetch, advancing the HighWatermark when all ISR members have caught up. `acks=-1` Produce requests block until the HW advances past the written records.

**acks=-1 flow** — After appending to the local log, `handleProduce` polls `partition.HighWatermark()` until it advances to cover the new records (or `req.TimeoutMs` elapses). In single-broker mode (ISR=[leader]) this returns immediately. In multi-broker mode it waits for all followers to fetch.
