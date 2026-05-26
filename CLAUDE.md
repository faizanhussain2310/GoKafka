# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Run

```bash
# Build both binaries
go build -o bin/broker cmd/broker/main.go
go build -o bin/kafkactl cmd/kafkactl/main.go

# Run broker (default port 9092)
./bin/broker --data-dir ./data

# Run with all options
./bin/broker --broker-id 1 --host localhost --port 9092 --data-dir ./data --config config.yaml
```

## Testing

Wire-protocol test suite (no Kafka CLI tools required):

```bash
./scripts/e2e.sh
```

This builds the broker, starts it, runs 9 wire-level tests (ApiVersions, CreateTopics,
Metadata, Produce, ListOffsets, Fetch, FindCoordinator, OffsetCommit, OffsetFetch),
then shuts down. All tests should pass in under 1 second.

If you have the official Kafka CLI tools installed:

```bash
# Start broker
./bin/broker --data-dir ./test-data

# Verify protocol negotiation
kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# Create topic, produce, consume
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test --partitions 3 --replication-factor 1
echo "hello" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic test
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --from-beginning

# Consumer groups
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --group my-group --from-beginning
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group my-group --describe
```

## Architecture

This is a from-scratch Apache Kafka broker implementation in Go that speaks the real Kafka binary wire protocol. It is compatible with official Kafka CLI tools.

### Layers (top to bottom)

**Network** (`internal/network/`) — TCP server with goroutine-per-connection. Handles framing, reads the 4-byte length prefix, and dispatches to `RequestHandler`.

**Protocol** (`internal/protocol/`) — Binary encoder/decoder for Kafka wire format. `types.go` provides primitive encoding (varint, varlong, nullable strings, byte arrays). `request.go` handles request/response headers with correlation IDs. `api/` contains 14 API implementations.

**Broker** (`internal/broker/`) — Routes decoded requests to the correct handler. `handler.go` is the central dispatch for all 14 APIs. `offset_manager.go` stores consumer group offsets in memory.

**Topic** (`internal/topic/`) — `manager.go` handles topic CRUD and routes produce/fetch to the correct partition. Partitions use murmur2-like hashing for key-based assignment.

**Storage** (`internal/storage/`) — Append-only log engine per partition. Each partition log (`log.go`) is composed of rolling segments (`segment.go`). Segments have a sparse offset index and time index for O(log n) seeks (`index.go`). Records use Kafka's RecordBatch format (magic byte 2) with CRC32C checksums (`record.go`).

**Coordinator** (`internal/coordinator/`) — Consumer group state machine. Groups transition through 5 states: `Empty → PreparingRebalance → CompletingRebalance → Stable → Dead`. `group.go` implements the state machine; `coordinator.go` manages all groups and runs a background session timeout checker.

### Implemented APIs (14 total)

| API | Key |
|-----|-----|
| 0 Produce | Write record batches |
| 1 Fetch | Read with long-polling (minBytes + maxWaitMs) |
| 2 ListOffsets | Earliest/latest/timestamp offsets |
| 3 Metadata | Cluster topology |
| 8/9 OffsetCommit/Fetch | Consumer position tracking |
| 10 FindCoordinator | Route to group coordinator |
| 11-14 JoinGroup/SyncGroup/Heartbeat/LeaveGroup | Full group rebalance protocol |
| 18 ApiVersions | Version negotiation |
| 19 CreateTopics | Topic creation |

### Key design decisions

- **Storage**: Sparse indexing means not every offset is indexed — seek by scanning index entries with binary search, then scan forward in the segment file.
- **Consumer groups**: Two-phase join (JoinGroup then SyncGroup). Generation numbers fence zombie members. Rebalance triggered on any membership change.
- **Concurrency**: All shared state (`TopicManager`, `Coordinator`, `OffsetManager`) protected by `sync.RWMutex`. One goroutine per connection.
- **Configuration**: Loaded via Viper from `config.yaml` or CLI flags. See `pkg/config/config.go` for all fields.
- **Metrics**: Prometheus metrics defined in `pkg/metrics/metrics.go`, exposed at `/metrics`.

## kafkactl CLI

`cmd/kafkactl/main.go` is a stub — it prints usage hints but does not connect to the
broker over the wire. Use official Kafka CLI tools for real operations.
