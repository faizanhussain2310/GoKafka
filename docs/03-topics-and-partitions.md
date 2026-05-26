# Phase 3: Topics & Partitions

## Overview

This document explains Kafka's core organizational primitives — topics and partitions. Topics are logical streams of records, but partitions are where the real work happens: they're the unit of storage, replication, ordering, and parallelism.

---

## What IS a Topic?

### The Logical Stream

A **topic** is a named, append-only log of records. Think of it as:
- A database table (but append-only, no updates/deletes)
- A message queue (but persistent and replayable)
- An event stream (but partitioned for parallelism)

**Examples:**
```
Topic: user-clicks
Records: {"userId": "123", "action": "click", "timestamp": ...}

Topic: financial-transactions
Records: {"from": "account-A", "to": "account-B", "amount": 100.00}

Topic: application-logs
Records: {"level": "ERROR", "message": "Database timeout"}
```

### Schema? What Schema?

Kafka topics have **no enforced schema at the broker level**. A topic is just a sequence of byte arrays (keys and values). Schema enforcement happens outside:

1. **Schema Registry** (Confluent/open-source): Stores Avro/Protobuf/JSON schemas, validates on produce/consume
2. **Application-level**: Producers/consumers agree on a format
3. **None**: YOLO mode, pray your data is correct

Why no broker-side schema? **Flexibility and performance.** The broker doesn't deserialize messages — it just forwards bytes. Schema evolution happens client-side.

**How serialization actually works — the three cases:**

The Kafka client library calls your configured `Serializer` before sending and your configured `Deserializer` after receiving. The broker sees raw bytes in all three cases.

**Case 1 — Schema Registry (Avro/Protobuf):**
```
Producer:
  1. App passes POJO to producer.send()
  2. KafkaAvroSerializer calls Schema Registry: "give me ID for this schema"
  3. Schema Registry returns schemaId=5
  4. Serializer encodes: [0x00][schemaId: 4 bytes][avro_bytes...]
  5. These bytes go to the broker

Consumer:
  1. Reads [0x00][5][avro_bytes...]
  2. KafkaAvroDeserializer calls Schema Registry: "schema for ID=5"
  3. Decodes avro_bytes using that schema → returns POJO
```
Benefits: schema validation, backward/forward compatibility, schema evolution without breaking old consumers.

**Case 2 — Application agreement (JSON/Protobuf without registry):**
```
Producer: json.Marshal(data) → passes bytes to producer
Broker: stores bytes, no idea it's JSON
Consumer: receives bytes → json.Unmarshal(bytes, &result)

If producer renames a field without telling the consumer team → silent parse error or wrong data.
Kafka never detects this. No contract enforcement.
```

**Case 3 — Raw bytes:**
Producer passes `[]byte` directly. Consumer interprets however it wants. Only viable for simple, never-changing payloads.

---

## What IS a Partition?

### The Physical Unit

A **partition** is:
- One append-only log (Phase 2: `storage.Log`)
- Stored on one or more brokers (replicas)
- The **unit of ordering**: records within a partition are totally ordered
- The **unit of parallelism**: consumers process partitions independently

**Key insight:** A topic with N partitions = N independent logs that happen to share a name.

**Storage: each broker stores only its own partitions on its local disk.** There is no central storage. Kafka is a shared-nothing architecture — no NFS, no SAN.

```
Machine 1 (Broker1): /var/kafka/data/
  orders-0/  ← Leader for partition 0
  orders-2/  ← Follower replica of partition 2 (copy pulled from Broker3)

Machine 2 (Broker2): /var/kafka/data/
  orders-1/  ← Leader for partition 1
  orders-0/  ← Follower replica of partition 0 (copy pulled from Broker1)
```

Local disk = fastest I/O path. Zero-copy sendfile() works directly from local disk to socket.

### Topic = Collection of Partitions

```
Topic: user-clicks (3 partitions)

Partition 0:  [msg0] [msg1] [msg2] ...
Partition 1:  [msg3] [msg4] [msg5] ...
Partition 2:  [msg6] [msg7] [msg8] ...

Each partition is an independent storage.Log on disk.
```

---

## Consumer Groups

A **consumer group** is a set of consumers that collectively consume all partitions of a topic — each partition is assigned to exactly one consumer in the group at a time.

```
Topic: orders (4 partitions)

Consumer Group "payment-service":         Consumer Group "analytics-service":
  worker-1 → partition 0, partition 1       worker-A → partition 0, partition 2
  worker-2 → partition 2                    worker-B → partition 1, partition 3
  worker-3 → partition 3

  Each message processed ONCE by           SAME messages, processed independently.
  payment-service.                         analytics-service has its own offset tracking.
```

Multiple consumer groups = multiple independent reads of the same data. One group doesn't affect another's position.

**Key properties:**
- Within a group: each partition → exactly one consumer (no duplicate processing)
- Across groups: all groups receive all messages independently (pub-sub semantics)
- A **group coordinator** (one specific broker per group) manages membership, triggers rebalances, and stores committed offsets in `__consumer_offsets` (an internal Kafka topic with 50 partitions). The coordinator for a group is whichever broker leads `__consumer_offsets` partition `hash(groupId) % 50`. Consumers send heartbeats to it every `heartbeat.interval.ms` (default 3s); if no heartbeat for `session.timeout.ms` (default 45s), consumer is declared dead → rebalance triggered

**Fewer consumers than partitions:** Kafka distributes partitions round-robin. Some consumers handle multiple partitions:
```
5 partitions, 3 consumers:
  Consumer 1: partitions [0, 3]
  Consumer 2: partitions [1, 4]
  Consumer 3: partition [2]
```
One consumer polls all its assigned partitions per `poll()` call. If processing can't keep up, add consumers (up to the partition count limit).

**Rebalancing:** When consumers join/leave or partitions are added, the group must re-assign partitions. In classic mode, ALL consumers pause during rebalance (~100ms–30 seconds). Modern Kafka (2.4+) uses incremental cooperative rebalance — only affected partitions are reassigned, others continue processing.

---

## The Parallelism Ceiling

### Hard Limit on Consumer Count

**Rule:** A consumer group can have **at most** as many consumers as there are partitions.

```
Topic: events (10 partitions)

Consumer Group "analytics" (3 consumers):
  Consumer A: partitions 0, 1, 2, 3
  Consumer B: partitions 4, 5, 6
  Consumer C: partitions 7, 8, 9

Consumer Group "database-sync" (10 consumers):
  Consumer 0: partition 0
  Consumer 1: partition 1
  ...
  Consumer 9: partition 9

Consumer Group "overstaffed" (15 consumers):
  Consumer 0-9: one partition each
  Consumer 10-14: IDLE (no partitions assigned)
```

**Why this matters:**
- Want to scale to 100 consumers? You need ≥100 partitions.
- Have 1000 partitions but only 10 consumers? Each consumer handles 100 partitions.
- Partition count is set at topic creation and **cannot be decreased** (more on this below).

### Producer Parallelism

Producers are simpler — they can write to any partition at any time. With N partitions, N producers can write simultaneously without contention.

---

## The Ordering Guarantee Contract

### Total Order Within a Partition

Kafka guarantees that records in a single partition are **totally ordered** by offset:

```
Partition 0:
  Offset 0: {"user": "alice", "action": "login"}
  Offset 1: {"user": "alice", "action": "view-page"}
  Offset 2: {"user": "alice", "action": "logout"}

Consumer reads offsets 0, 1, 2 → sees events in order.
```

### No Global Order Across Partitions

Across partitions, there is **no ordering guarantee**:

```
Partition 0:
  Offset 0: {"user": "alice", "action": "login"} @ 10:00:00

Partition 1:
  Offset 0: {"user": "bob", "action": "purchase"} @ 09:59:59

Consumer subscribing to both partitions might see:
  1. bob's purchase (09:59:59)
  2. alice's login (10:00:00)

Or:
  1. alice's login (10:00:00)
  2. bob's purchase (09:59:59)

Kafka makes no promises about the order events are delivered
across partitions, even if their timestamps suggest an order.
```

**Why this matters:** If your use case requires global ordering (e.g., financial ledger), use **1 partition**. But you sacrifice parallelism — throughput is capped at ~100K msg/sec for a single partition.

### Ordering per Key

Most use cases don't need global order — they need **per-key order**:

```
Topic: user-events (key = userID)

Producer sends:
  {"key": "alice", "value": {"action": "login"}}   → Partition 0
  {"key": "alice", "value": {"action": "logout"}}  → Partition 0 (same key!)
  {"key": "bob",   "value": {"action": "login"}}   → Partition 1

Consumer on Partition 0 sees alice's events in order.
Consumer on Partition 1 sees bob's events in order.

No cross-user ordering guarantee (and we don't need it).
```

This is the **sweet spot**: per-key order + parallelism.

---

## The murmur2 Hash: Deterministic Partition Assignment

### How Keys Map to Partitions

When a producer sends a record with a key, Kafka computes:

```
partition = murmur2(key) % numPartitions
```

**murmur2** is a fast, non-cryptographic hash function:
- ~2 CPU cycles per byte (faster than CRC32, much faster than SHA256)
- Good distribution (low collision rate, avoids hotspots)
- Not cryptographically secure (but we don't need that)

**Example:**
```go
key := []byte("user-12345")
hash := murmur2(key)  // e.g., 0x8F3A29B1
partition := hash % 10  // 10 partitions → partition 1
```

### Why Not CRC32 or SHA256?

- **CRC32:** Designed for error detection, not uniform distribution. Similar input strings produce similar CRC values → clustering → uneven partition load.
- **SHA256:** Cryptographically secure (collision-resistant against adversaries) but ~10x slower. Security overhead is wasted for routing — no adversary is crafting keys to hit the same partition.

**murmur2** achieves uniform distribution (avalanche effect: one bit change in input → ~50% of output bits flip) at ~500M hashes/sec per core. SHA256 does ~50M/sec.

### Partition Key Selection

The key must distribute evenly AND group related messages on the same partition:

```
Good keys (high cardinality, uniform distribution):
  userId, orderId, deviceId, sessionId

Bad keys (hotspots):
  country → "US" gets 90% of traffic
  event_type → "page_view" gets 99% of traffic
  null → round-robin, loses ordering guarantee
```

If your top 10 key values represent >30% of traffic, you have a hotspot. Fix: use a composite key (`"US-" + userId`) to add entropy while preserving grouping.

### The Rekeying Problem

**Critical constraint:** If you change the partition count, the same key hashes to a **different partition**:

```
Initial: 10 partitions
  murmur2("user-123") % 10 = 3

After adding 5 partitions: 15 partitions
  murmur2("user-123") % 15 = 8

All of user-123's old records are on partition 3.
All new records go to partition 8.

Consumer reading partition 8 sees incomplete history!
```

**Solution:** **Never change partition count** after creation (or accept a painful rekeying process).

**How to rekey:** Create a new topic with the desired partition count, write a consumer-producer app that reads from old topic and writes to new topic, then switch all apps to the new topic.

---

## Partition Leader & Replicas

### The Replication Model

Each partition has:
- **1 leader:** The only replica that serves reads/writes
- **N-1 followers:** Replicas that pull from the leader to stay in sync

**Why only leader serves requests?** If followers could serve reads, a consumer might read from a follower that hasn't replicated the latest writes yet — seeing data "disappear" on the next read from a different replica. Routing all reads to the leader guarantees read-your-own-writes consistency with zero quorum overhead.

**Followers are always on different brokers than the leader** — the entire point is fault tolerance. If a leader and follower shared a machine, one hardware failure would kill both. Kafka also supports rack-aware placement to spread replicas across different power domains.

**Example:**
```
Topic: orders (replication factor 3)

Partition 0:
  Leader: Broker 1
  Followers: Broker 2, Broker 3

All produce/consume requests for partition 0 → Broker 1.
Brokers 2 and 3 fetch from Broker 1 to replicate data.
```

### Replica Placement (Multi-Broker)

In a multi-broker cluster, replicas are spread across brokers:

```
3 brokers, 3 partitions, replication factor 3:

Partition 0: Leader=Broker1, Followers=[Broker2, Broker3]
Partition 1: Leader=Broker2, Followers=[Broker3, Broker1]
Partition 2: Leader=Broker3, Followers=[Broker1, Broker2]

Each broker is the leader for 1 partition, follower for 2 partitions.
Load is balanced.
```

**Who decides leader and follower:** The Kafka Controller (one broker elected via Raft/ZooKeeper) assigns replicas at topic creation using a round-robin algorithm. The first replica in the assignment list is the "preferred leader." A single broker can be leader for many partitions simultaneously — in a 3-broker, 12-partition cluster, each broker typically leads ~4 partitions.

**Leader election on failure:** When a broker dies, the controller picks the first alive member of each affected partition's ISR (In-Sync Replicas) as the new leader. If the ISR is empty, the partition goes offline (unless `unclean.leader.election.enable=true`, which risks data loss). Full election mechanics are covered in Phase 7.

**ISR (In-Sync Replicas):** The set of replicas that are "caught up" with the leader. A replica is in the ISR if it has sent a FetchRequest to the leader within the last `replica.lag.time.max.ms` (default 30s). If a follower stops fetching (crash, severe GC, network partition), it is removed from the ISR after 30s. It rejoins automatically once it catches back up.

**High Water Mark (HWM):** The offset up to which ALL ISR members have replicated. Consumers can only read up to the HWM — not the leader's LEO (Log End Offset). This prevents consumers from reading data that might be lost if the leader fails before replication completes.

```
Leader LEO = 1000  (has written up to here)
ISR = [Leader(1000), B2(995)]
HWM = 995  (min of ISR fetch offsets)
Consumers see: offsets 0-994 only
```

**`min.insync.replicas`:** If ISR shrinks below this threshold, producers with `acks=all` get `NotEnoughReplicasException` rather than silently writing data that could be lost. Set to 2 with replication-factor=3 for strong durability.

**In Phase 3 (single-node):** All partitions have leader=Broker0, followers=[]. Replication comes in Phase 7.

---

## Metadata Flow: How Clients Find Partition Leaders

### The Metadata Request/Response

Clients don't know which broker hosts which partition — they **discover it dynamically**:

**Flow:**
```
1. Client connects to ANY broker (bootstrap server)
2. Client sends Metadata request: "Where is topic 'orders'?"
3. Broker responds:
     Topic: orders
       Partition 0: Leader=Broker1 (host: broker1.example.com:9092)
       Partition 1: Leader=Broker2 (host: broker2.example.com:9092)
       Partition 2: Leader=Broker3 (host: broker3.example.com:9092)
4. Client caches this metadata
5. Client connects directly to Broker1 for partition 0, Broker2 for partition 1, etc.
```

### Metadata Refresh

Metadata can become stale:
- Leader fails, new leader is elected
- Partition is added (if broker allows auto-creation)

**When metadata is stale:**
```
Client sends Produce to Broker1 for partition 0.
Broker1 is no longer the leader (failed over to Broker2).
Broker1 responds: NOT_LEADER_FOR_PARTITION (error code 6)

Client marks metadata as stale, re-fetches metadata, retries request to new leader.
```

**Metadata refresh triggers:**
- Explicit: `metadata.max.age.ms` (default 5 minutes)
- Implicit: On `NOT_LEADER_FOR_PARTITION` error
- Explicit API call: `client.refreshMetadata()`

---

## Why Can't You Shrink Partition Count?

### The Technical Impossibility

**Problem:** Reducing partitions requires redistributing data:

```
Before: 10 partitions
  Partition 7: [msg0, msg1, msg2, ...]

After: 5 partitions
  Where does Partition 7's data go?
  - Can't append to Partition 2 (breaks offsets)
  - Can't merge partitions (consumers have cached offsets)
  - Can't rehash keys (old consumers still read old data)
```

**The only solution:** Create a new topic with fewer partitions and copy all data over. This is:
- Slow (copy all data, potentially TBs)
- Risky (during transition, data exists in two places)
- Breaks consumer offsets (all consumers must reset)

Kafka simply **forbids** it. Partition count can only **increase**.

### Adding Partitions: Safe but Limited

You **can** add partitions:

```
kafka-topics.sh --alter --topic orders --partitions 15
```

But:
- **New records with keys** hash to new partitions (breaks per-key ordering for those keys)
- **Existing data** stays on old partitions
- **Consumers** must rebalance to handle new partitions

**Best practice:** Choose partition count carefully upfront. Better to slightly over-partition (100 partitions when you need 50) than under-partition.

---

## Practical Partition Count Selection

### Rule of Thumb

```
partitions = max(
  throughput_target / single_partition_throughput,
  consumer_parallelism_target
)
```

**Example 1: High throughput**
```
Target: 1 GB/sec produce throughput
Single partition: ~50 MB/sec (network + disk limited)
Partitions needed: 1000 MB / 50 MB = 20 partitions
```

**Example 2: High consumer parallelism**
```
Target: 100 independent consumers (each processing a shard)
Partitions needed: 100
```

**Example 3: Low throughput, many consumers**
```
Target: 1 MB/sec (log aggregation)
Consumer parallelism: 10
Partitions needed: 10 (throughput is fine, parallelism drives count)
```

### Costs of Over-Partitioning

More partitions = more overhead:
- **More open files:** Each partition = 3 file handles (log, index, timeindex)
  - 10,000 partitions = 30,000 file handles (may exceed OS limit)
- **More memory:** Each partition holds some metadata (~1 KB per partition)
- **Slower leader election:** If a broker fails, all its partitions must elect new leaders
  - 10,000 partitions = 10,000 elections = ~10-30 seconds downtime

**Practical max:** ~4,000 partitions per broker (LinkedIn uses ~4,000; Uber uses ~2,000).

### Costs of Under-Partitioning

- **Throughput ceiling:** Can't exceed single-partition throughput (~50-100 MB/sec)
- **No horizontal scaling:** Can't add more consumers to speed up processing
- **Hotspots:** If one partition gets 10x more data than others, it becomes a bottleneck

**Recommendation:** Aim for 10-100 partitions per topic unless you have specific reasons for more/less.

---

## What We Built in Phase 3

- `topic/partition.go`: Partition struct wrapping `storage.Log`
- `topic/topic.go`: Topic struct managing multiple partitions, murmur2-like hashing
- `topic/manager.go`: TopicManager for CRUD operations, metadata generation
- `protocol/api/create_topics.go`: CreateTopics API request/response
- `broker/handler.go`: Updated to integrate TopicManager, handle CreateTopics
- `cmd/broker/main.go`: Updated to pass data directory to handler
- `docs/03-topics-and-partitions.md`: This document

**Test it:**
```bash
# Start broker
go run cmd/broker/main.go --data-dir ./test-data

# Create a topic (using kafka-topics.sh or kafkacat)
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic my-topic --partitions 3 --replication-factor 1

# List topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Describe topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic my-topic
```

**Next:** Phase 4 will add the Produce API so you can actually write records to these partitions.
