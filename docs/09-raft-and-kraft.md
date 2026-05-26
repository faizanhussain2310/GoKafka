# 09 — Raft and KRaft

## Why This Matters

Every design decision in phases D1–D3 depends on one assumption: there is a single source of truth for cluster metadata — which brokers are alive, who leads each partition, and what the ISR is. Right now that truth lives in memory in a single process. If the broker restarts, it is gone.

KRaft (KIP-500) makes that truth *replicated and durable* using the Raft consensus algorithm. It is the last piece needed to go from a restartable single-broker to a genuine multi-broker cluster.

---

## Raft in 5 Minutes

Raft is a consensus algorithm: a group of nodes agree on a sequence of values (a log) even if some nodes crash.

**Three roles:**
- **Leader** — accepts writes, replicates to followers
- **Follower** — replicates from leader, votes in elections
- **Candidate** — running for leader after a timeout

**Normal operation (term N, stable leader):**
```
Client writes "set x=5"
  ▼
Leader appends entry to its log (index 42, term N)
  ▼
Leader sends AppendEntries(index=42, entry) to all followers
  ▼
Majority (≥ N/2 + 1) acknowledge
  ▼
Leader marks entry "committed" (commitIndex = 42)
  ▼
Leader sends response to client
  ▼
Next AppendEntries piggybacks commitIndex=42
  ▼
Followers apply entry to their state machines
```

**Leader election (leader missed, term N+1):**
```
Follower times out (no heartbeat from leader)
  ▼
Becomes Candidate, increments term to N+1
  ▼
Sends RequestVote(term=N+1, lastLogIndex=42, lastLogTerm=N) to all
  ▼
Peers vote Yes if: their term ≤ N+1 AND their log is not more up-to-date
  ▼
Candidate with majority becomes new Leader for term N+1
  ▼
Sends empty AppendEntries (heartbeats) to assert leadership
```

**Key safety property:** A leader is only elected if it has all committed entries. This means committed entries are never lost, even across elections.

---

## How Kafka Uses Raft (KRaft / KIP-500)

Before Kafka 3.0, cluster metadata lived in ZooKeeper (a separate 3-5 node quorum). This meant:
- Two systems to operate (Kafka + ZooKeeper)
- Slow failover (ZooKeeper session timeout + controller re-election: typically 30–60s)
- 200,000 partition hard limit (ZooKeeper can't handle more znodes)

KRaft eliminates ZooKeeper by embedding Raft directly into Kafka brokers.

**Dedicated controller nodes (or combined):**
```
Broker 1 (controller + data)  ─┐
Broker 2 (controller + data)  ─┤── Raft group owns __cluster_metadata topic
Broker 3 (controller + data)  ─┘

Broker 4 (data only) ─── follows __cluster_metadata topic (passive)
Broker 5 (data only) ─── follows __cluster_metadata topic (passive)
```

The `__cluster_metadata` topic is the Raft log. Every mutation to cluster state is an append to this log.

---

## The Metadata Log Record Types

Every state change is a typed record appended to the log. Our `internal/raft/metadata.go` mirrors the real schema:

| Record Type | When Appended | What It Stores |
|-------------|--------------|----------------|
| `BrokerRegistration` | Broker starts up | BrokerID, host, port, rack, epoch |
| `BrokerFence` | Controller declares broker dead | BrokerID, epoch |
| `TopicRecord` | Topic created | TopicID, name |
| `PartitionRecord` | Partition assignment set | LeaderID, replicas, ISR |
| `ISRChange` | Replica joins/leaves ISR | New ISR list, leader epoch |
| `LeaderChange` | New partition leader elected | New leader, incremented epoch |
| `RemoveTopic` | Topic deleted | TopicID |
| `ControllerChange` | Active controller changes | New controller ID, epoch |

All brokers replay this log on startup to reconstruct their view of cluster state. Because the log is ordered and all nodes apply it in the same order, all brokers converge to the same state.

---

## Controller Epochs and Fencing

Every controller election increments the **controller epoch**. Every partition leadership change increments the **leader epoch**. These numbers are stamped on every request.

When a broker receives a LeaderAndIsr request with a stale epoch, it rejects it with `FencedLeaderEpoch`. This prevents a zombie leader (a broker that was partitioned away, elected, and is now sending writes) from corrupting data when it rejoins.

```
Normal operation:
  Controller (epoch=5) → LeaderAndIsr(partition=orders-0, leader=broker1, leaderEpoch=3)
  broker1 accepts, starts leading orders-0

Network partition — old controller isolated:
  Old controller (epoch=5) → LeaderAndIsr(partition=orders-0, leader=broker1, leaderEpoch=3)
  New controller (epoch=6) → LeaderAndIsr(partition=orders-0, leader=broker2, leaderEpoch=4)

broker2 is now leading orders-0 with leaderEpoch=4.
If broker1 somehow tries to write:
  broker1 sends Produce(leaderEpoch=3) to broker2
  broker2 rejects → FencedLeaderEpoch
```

---

## What `internal/raft/` Contains Today

```
internal/raft/
  metadata.go   — all record type definitions (mirrors real KRaft schema)
  store.go      — MetadataStore interface + MemoryMetadataStore (non-replicated)
```

The `MemoryMetadataStore` is what the controller uses today. It is correct for single-broker; it just isn't replicated or durable across restarts.

---

## How to Implement D4 (Adding Real Raft)

Step 1: Add the dependency
```bash
go get go.etcd.io/etcd/raft/v3
```

Step 2: Implement `RaftMetadataStore` in `internal/raft/raft_store.go`

```go
type RaftMetadataStore struct {
    node      raft.Node          // etcd/raft node
    storage   raft.MemoryStorage // or WAL-backed storage
    peers     []raft.Peer        // other controller nodes
    // ... in-memory state (same fields as MemoryMetadataStore)
}
```

Key integration points with `etcd/raft`:
- `node.Tick()` — must be called every ~100ms (drives heartbeats and election timeouts)
- `node.Ready()` — channel that fires when there are entries to persist, messages to send, or entries to apply
- `node.Propose(ctx, data)` — proposes a new log entry (our `Apply()` call)
- `raft.Storage` interface — persists the Raft log to disk (WAL file)

Step 3: The `Apply()` method becomes:
```go
func (s *RaftMetadataStore) Apply(record MetadataRecord) error {
    data, _ := json.Marshal(record)
    return s.node.Propose(context.Background(), data)
    // When committed, the ready loop calls s.applyRecord(record)
}
```

Step 4: The ready loop (one goroutine):
```go
for {
    select {
    case rd := <-s.node.Ready():
        s.storage.Append(rd.Entries)         // persist to WAL
        s.sendMessages(rd.Messages)          // send to peers over gRPC
        for _, entry := range rd.CommittedEntries {
            s.applyRecord(entry)             // update in-memory state
        }
        s.node.Advance()
    case <-ticker.C:
        s.node.Tick()
    }
}
```

Step 5: Replace in `controller.go`:
```go
// Before (D3):
ctrl := controller.NewController(30000)

// After (D4):
raftStore := raft.NewRaftMetadataStore(brokerID, peers)
ctrl := controller.NewControllerWithStore(30000, raftStore)
```

The controller logic (`controller.go`) does not change — it only calls `MetadataStore` methods.

---

## Sequence: Broker Startup with KRaft

```
Broker 3 starts
  │
  ├─ Opens WAL, replays Raft log to restore in-memory state
  │
  ├─ Joins Raft group as Follower (or Candidate if quorum lost)
  │
  ├─ Active controller receives BrokerRegistration record (via Raft Apply)
  │    → All nodes see: broker 3 is alive
  │
  ├─ Controller assigns partitions → appends PartitionRecord + LeaderChange records
  │    → All nodes see: broker 3 leads partition orders-0
  │
  ├─ Controller sends LeaderAndIsr(API key 4) directly to broker 3
  │    → broker 3 starts serving Produce/Fetch for orders-0
  │
  └─ Followers for orders-0 start ReplicaFetcher → broker 3 (D1)
```

---

## Key Differences: Current (D3) vs Full KRaft (D4)

| Aspect | D3 (today) | D4 (KRaft) |
|--------|-----------|------------|
| Metadata storage | In-memory | Replicated Raft log (WAL) |
| Controller failure | Entire cluster loses metadata | New Raft leader elected in seconds |
| Broker restart | Loses partition assignments | Replays log, rejoins cluster |
| Metadata changes visible to | Single process | All cluster nodes simultaneously |
| Fencing | Controller epoch (in-memory) | Controller epoch in durable log |
| Scalability | Single process | Up to 3-5 controller nodes |
