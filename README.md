# Kafka Broker in Go

A from-scratch implementation of an Apache Kafka broker in Go. Speaks the real Kafka binary wire protocol and is compatible with official Kafka CLI tools (`kafka-topics.sh`, `kafka-console-producer.sh`, `kafka-console-consumer.sh`, etc.).

Built as a deep-dive learning project to understand distributed systems internals: binary protocol design, append-only storage engines, consumer group coordination, and replication.

## What This Is

- A single-broker Kafka implementation (~7,000 lines of Go)
- 14 Kafka APIs implemented at the wire protocol level
- Compatible with the official Apache Kafka CLI tools
- Append-only log storage with sparse indexing and segment rolling
- Full consumer group coordination (JoinGroup/SyncGroup/Heartbeat/LeaveGroup state machine)
- Replication framework with ISR tracking, leader epochs, and follower fetching

## What This Is Not

- Not production-ready. No fsync guarantees, no multi-broker tested deployment, no authorization.
- Not a drop-in Kafka replacement. Single-broker only; controller/Raft layer is in-memory.
- The `kafkactl` CLI is a stub that prints usage hints — use official Kafka tools instead.

## Build and Run

```bash
go build -o bin/broker cmd/broker/main.go
./bin/broker --data-dir ./data
```

The broker listens on `localhost:9092` by default. Prometheus metrics are exposed at `localhost:9093/metrics`.

All flags:
```
--broker-id N       Broker ID (default 0)
--host HOST         Listen address (default localhost)
--port PORT         Listen port (default 9092)
--data-dir PATH     Partition log storage directory
--config FILE       Optional YAML config file
```

## Testing with Official Kafka Tools

```bash
# Verify protocol negotiation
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

# Consumer groups
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --group my-group --from-beginning
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --describe
```

## Wire-Protocol Test Suite (no Kafka tools required)

If you don't have the Kafka CLI tools installed, you can verify the broker is working
correctly using the included Go test script. It tests 9 core APIs directly over TCP:

```bash
./scripts/e2e.sh
```

Expected output:
```
  PASS  ApiVersions (14 APIs advertised)
  PASS  CreateTopics
  PASS  Metadata (105 bytes)
  PASS  Produce (baseOffset=0)
  PASS  ListOffsets (46 bytes)
  PASS  Fetch (62 bytes returned)
  PASS  FindCoordinator
  PASS  OffsetCommit (offset=5)
  PASS  OffsetFetch (committed offset=5)

All tests passed in ~500ms
```

The script builds the broker, starts it, runs the tests, and shuts it down. To test
against an already-running broker: `go run scripts/e2e.go --broker localhost:9092`.

## Architecture

```
internal/
  network/       TCP server, goroutine-per-connection, 4-byte frame reading
  protocol/      Binary encoder/decoder (varint, zigzag, nullable strings)
    api/         14 API request/response type definitions
  broker/        Request dispatcher, offset manager, producer state
  storage/       Append-only log: segments, sparse index, time index, CRC32C
  topic/         Topic registry, partition management, key-based routing
  coordinator/   Consumer group state machine (Empty->Stable->Dead)
  controller/    Leader election, broker registry, failure detection
  replication/   Replica fetcher, Kafka wire client, ISR management
  raft/          KRaft metadata types and store interface (in-memory)
pkg/
  config/        Viper-based configuration (YAML + CLI flags)
  metrics/       Prometheus counters and histograms
```

### Implemented APIs

| # | API | Purpose |
|---|-----|---------|
| 0 | Produce | Write record batches to partition logs |
| 1 | Fetch | Read with long-polling (minBytes + maxWaitMs) |
| 2 | ListOffsets | Earliest/latest/timestamp-based offset lookup |
| 3 | Metadata | Cluster topology, topic/partition info |
| 8 | OffsetCommit | Persist consumer group positions |
| 9 | OffsetFetch | Retrieve committed offsets |
| 10 | FindCoordinator | Route client to group coordinator |
| 11 | JoinGroup | First phase of consumer group join |
| 12 | SyncGroup | Second phase: distribute partition assignments |
| 13 | Heartbeat | Keep group membership alive |
| 14 | LeaveGroup | Graceful group departure |
| 18 | ApiVersions | Version negotiation |
| 19 | CreateTopics | Topic creation |
| 6 | LeaderAndIsr | Internal replication API |

### Storage Engine

Each partition is an independent append-only log stored as rolling segments:

```
data/orders-0/
  00000000000000000000.log          # RecordBatch data (magic byte 2)
  00000000000000000000.index        # Sparse offset index (8-byte count header)
  00000000000000000000.timeindex    # Timestamp index for time-based seeks
```

- Segments roll at configurable size thresholds
- Sparse indexing: not every offset is indexed, binary search + forward scan
- CRC32C (Castagnoli) checksums on every RecordBatch
- Time-based and size-based retention with background cleanup

### Consumer Groups

Full two-phase join protocol with 5 group states:

```
Empty -> PreparingRebalance -> CompletingRebalance -> Stable -> Dead
```

- Generation numbers fence zombie consumers
- Session timeout detection runs in a background goroutine
- Last member to join becomes group leader (assigns partitions)
- Rebalance triggered on any membership change

## Documentation

- [`docs/CONCEPTS.md`](./docs/CONCEPTS.md) — 23 sections covering every design decision: wire format, storage layout, consumer groups, replication, Raft/KRaft, with worked examples
- [`docs/`](./docs/) — Per-topic guides (wire protocol, storage, partitions, producer, consumer, groups, replication, hardening, Raft)
- [`docs/kafka-flow.html`](./docs/kafka-flow.html) — Interactive 6-tab visualization of request flows

## Known Limitations

- Single-broker only; multi-broker replication is structurally present but untested
- No authentication or authorization (SASL/ACLs)
- No transactions or exactly-once semantics
- Consumer offsets stored in append-only WAL (no compaction, no fsync)
- No log compaction (only time/size-based retention)
- Controller state is in-memory; broker failure detection has no recovery path
- `kafkactl` CLI does not actually connect to the broker (it's a stub)

## Requirements

- Go 1.22+
- For integration testing: Apache Kafka CLI tools (from a Kafka distribution)

## License

MIT
