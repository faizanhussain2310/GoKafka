# Kafka Terminology Reference

This file clarifies the most commonly confused terms. Many of these words are overloaded — "leader" means different things in different contexts.

---

## The Most Confusing Terms Side-by-Side

| Term | What it is | Lives on | Scope |
|---|---|---|---|
| **Partition Leader** | Broker that owns reads/writes for a partition | Kafka broker (server) | Per partition |
| **Controller** | Broker that manages cluster-level decisions | Kafka broker (server) | Cluster-wide (1 per cluster) |
| **Group Coordinator** | Broker that manages one consumer group's membership | Kafka broker (server) | Per consumer group |
| **Transaction Coordinator** | Broker that manages one producer's transactions | Kafka broker (server) | Per transactional.id |
| **Client-Side Group Leader** | Consumer process that computes partition assignments | Consumer app (client) | Per rebalance |

---

## Broker-Side Roles (All Run on Kafka Servers)

### **Partition Leader**
The broker responsible for all reads and writes to a specific partition. Producers send records here. Consumers fetch from here. Follower brokers replicate from the leader.

```
Topic "orders" with 3 partitions across 3 brokers:
  Partition 0 → leader: Broker1, followers: Broker2, Broker3
  Partition 1 → leader: Broker2, followers: Broker1, Broker3
  Partition 2 → leader: Broker3, followers: Broker1, Broker2

One broker can lead many partitions simultaneously.
```

### **Partition Follower (Replica)**
A broker that replicates a partition's data from the leader. Followers never serve reads or writes — they only exist for fault tolerance. If the leader dies, a follower is promoted to leader.

### **Controller**
One broker in the cluster is elected controller. It manages cluster-level administrative decisions only — it does not handle data (no Produce/Fetch).

**Controller responsibilities:**
- Partition leader election when a broker fails
- Partition assignment when topics are created
- Broker lifecycle management (join, graceful shutdown, crash)
- ISR updates (adding/removing replicas from the In-Sync Replica list)

```
In KRaft (Kafka 3.3+): Controller is a Raft quorum of 3–5 nodes.
  Metadata stored in __cluster_metadata topic.
  Failover: milliseconds (log already replicated).

In ZooKeeper era (pre-3.3): One broker elected via ZooKeeper /controller znode.
  Failover: minutes (must re-read all metadata from ZooKeeper).
```

One broker can simultaneously be controller AND partition leader for some partitions — these are separate roles on the same process.

### **Group Coordinator**
The broker that hosts the partition of `__consumer_offsets` that a consumer group hashes to. It manages all group membership and offset tracking for that specific group. Normal brokers with an extra responsibility.

```
Which broker is coordinator for group "analytics"?
  murmur2("analytics") % 50 = 17
  → The broker that leads partition 17 of __consumer_offsets

Group coordinator responsibilities:
  - Receives and stores offset commits (OffsetCommit API)
  - Returns committed offsets on consumer restart (OffsetFetch API)
  - Orchestrates JoinGroup / SyncGroup rebalance protocol
  - Tracks heartbeats, detects dead members, triggers rebalances
  - Stores group membership state in memory
    (instanceId → assignment mapping for static membership)
```

### **Transaction Coordinator**
The broker that hosts the partition of `__transaction_state` that a transactional producer hashes to. Manages the lifecycle of transactions for that producer.

```
Which broker is transaction coordinator for producer "order-processor-1"?
  hash("order-processor-1") % 50 = partition N of __transaction_state
  → The broker leading that partition

Transaction coordinator responsibilities:
  - Issues and stores persistent PID (ProducerId) tied to transactional.id
  - Bumps ProducerEpoch on restart (fences zombie producers)
  - Receives AddPartitionsToTxn (registers which partitions are in the transaction)
  - Receives EndTxn(COMMIT/ABORT) and writes markers to __transaction_state
  - Tells each partition leader to write COMMIT/ABORT markers (WriteTxnMarkers)
```

---

## Client-Side Roles (Run in Consumer Application Processes)

### **Client-Side Group Leader (Group Leader)**
A consumer process (your application) elected by the coordinator to compute partition assignments during a rebalance. NOT a broker. NOT a special server.

```
What the group leader does:
  1. Receives the full member list from coordinator in JoinGroup response
  2. Runs partition assignment algorithm LOCALLY in-process (no network, no broker involvement)
  3. Sends computed assignments to coordinator via SyncGroup

What the group leader does NOT do:
  - No elevated broker privileges
  - No special network access
  - After SyncGroup: goes back to being a regular consumer
```

**Critical distinction:**
```
"Group Coordinator" = Kafka broker (server-side, manages protocol)
"Group Leader"      = consumer process (client-side, computes assignments)
These are completely different things on completely different machines.
```

---

## Identity Terms

### **groupId**
A string configured by the application. Identifies a logical group of consumers that share partition processing. Multiple independent consumer groups can read the same topic — each with their own committed offsets.

```
Topic "orders" with 3 reader groups:
  groupId="analytics" → at offset 50,000
  groupId="billing"   → at offset 49,200
  groupId="audit"     → at offset 50,000

All read the same data independently.
```

### **memberId**
A random UUID assigned by the coordinator when a consumer joins. Changes every time the consumer process restarts. Internal identifier — application code never sets this.

```
Consumer process starts → JoinGroup → coordinator assigns memberId="consumer-A-abc123"
Consumer process restarts → JoinGroup → coordinator assigns memberId="consumer-A-xyz789"
Coordinator sees two different memberIds → triggers two rebalances
```

### **group.instance.id (instanceId)**
An optional stable string set by the application in consumer config. Survives process restarts. Enables static membership — coordinator recognizes the returning instance and skips rebalance.

```
Consumer config: group.instance.id = "pod-7"

Process restarts:
  memberId changes (new UUID assigned)
  instanceId stays "pod-7" (set in config)
  Coordinator: "pod-7 reconnected within session.timeout" → no rebalance
```

### **transactional.id**
A stable string set by the producer application. Maps to a persistent PID on the transaction coordinator. Survives producer restarts — enables exactly-once semantics across sessions.

```
Producer config: transactional.id = "order-processor-instance-1"

Every restart: same transactional.id → same PID returned by transaction coordinator
              ProducerEpoch increments → fences any zombie from previous session
```

---

## Offset and Generation Terms

### **Offset**
A sequential integer (0, 1, 2, ...) that identifies a record's position within a specific partition. Per-partition — partition 0 and partition 1 each have their own independent offset sequence starting at 0. Offsets are immutable and permanent (until retention deletes the segment).

### **High Watermark (HWM)**
The offset of the next record that has been fully replicated to all ISR members. Consumers can only read up to the HWM — they never see records that haven't been confirmed by the full ISR yet.

```
Leader has offsets 0–100 written locally.
ISR followers have confirmed up to offset 97.
HWM = 98  ← consumers see offsets 0–97 only
Offsets 98–100 are written but not yet replicated — invisible to consumers
```

### **Last Stable Offset (LSO)**
For `read_committed` consumers: the offset of the oldest open (uncommitted) transaction. Consumers cannot read past the LSO. If a long-running transaction started at offset 50, the LSO is 50 — consumers are blocked at offset 49 even if thousands of committed records exist at higher offsets.

```
LSO ≤ HWM always.
Non-transactional topics: LSO = HWM (no open transactions to block on)
```

### **Consumer Lag**
The gap between the latest written offset (producer frontier) and the consumer's last committed offset. Growing lag = consumer falling behind. Lag approaching the retention window = risk of data loss when old segments are deleted.

```
Latest offset: 100,000
Consumer committed offset: 95,000
Lag: 5,000 records

Alert if: lag > (retention_period / 2)
          OR lag growth rate > producer write rate (consumer will never catch up)
```

### **Generation ID**
A monotonically incrementing integer per consumer group. Increments every time a rebalance starts. Acts as a **fencing token** — offset commits, heartbeats, and SyncGroup requests carrying an old generation ID are rejected with `ILLEGAL_GENERATION`. Prevents zombie consumers from corrupting group state.

```
Generation 5: Consumer-A owns partition 0
Consumer-A GC pause → evicted → rebalance → generation becomes 6
Consumer-A recovers, tries to commit: generationId=5
Coordinator: current generation is 6 → ILLEGAL_GENERATION → Consumer-A must rejoin
```

---

## Replication Terms

### **ISR (In-Sync Replicas)**
The set of replicas currently caught up with the partition leader. A replica is removed from ISR if it hasn't fetched from the leader within `replica.lag.time.max.ms` (default 30s — time-based, not byte-based). Only ISR members count toward `acks=all` acknowledgement.

### **ProducerId (PID)**
A numeric ID assigned by the broker to a producer. Used for idempotent deduplication — each batch carries (PID, Epoch, Sequence) so the broker can detect retried duplicates.

- **Non-transactional producers:** PID assigned at startup via `InitProducerIdRequest`. Lives in memory — lost on restart. Deduplication only within a single session.
- **Transactional producers:** PID tied to `transactional.id` — persistent across restarts. Same PID returned every time.

### **ProducerEpoch**
An integer that increments every time a transactional producer restarts. Stored alongside the PID in `__transaction_state`. Brokers reject batches with a stale epoch — this is the **zombie fencing** mechanism.

```
Producer restarts:
  First start:    PID=100, Epoch=0
  First restart:  PID=100, Epoch=1  ← old producer's Epoch=0 batches now rejected
  Second restart: PID=100, Epoch=2
```

### **LEO (Log End Offset)**
The offset of the next record to be written to a partition (the tip of the log). Each replica has its own LEO. The HWM is the minimum LEO across all ISR members.

---

## Internal Topics

| Topic | Partitions | Purpose |
|---|---|---|
| `__consumer_offsets` | 50 | Stores committed consumer group offsets + group membership state |
| `__transaction_state` | 50 | Stores transaction state (PID mapping, open/committed/aborted transactions) |
| `__cluster_metadata` | 1 (KRaft only) | Stores all cluster metadata (broker registrations, topic/partition records) |
