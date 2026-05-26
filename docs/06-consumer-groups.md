# Phase 6: Consumer Groups — Coordinated Consumption

## Overview

This document explains Kafka's consumer group protocol — how multiple consumers coordinate to divide partition processing, the rebalancing process, and why it's necessary.

---

## The Problem Consumer Groups Solve

### Without Groups
```
Topic: orders (10 partitions)

Consumer A reads: partitions 0-9 (all)
Consumer B reads: partitions 0-9 (all)  ← Duplicate processing!
Consumer C reads: partitions 0-9 (all)  ← Duplicate processing!
```

### With Groups
```
Topic: orders (10 partitions)
Group: "order-processors"

Consumer A: partitions 0, 1, 2, 3
Consumer B: partitions 4, 5, 6
Consumer C: partitions 7, 8, 9

Each partition processed exactly once!
```

**Custom partition assignment by weight:**
The built-in assignors (RangeAssignor, RoundRobin, Sticky) distribute partitions evenly without knowledge of server capacity. To weight by server capacity, you implement a custom `PartitionAssignor` in the consumer client. Each consumer includes its weight in the JoinGroup `protocols[]` metadata (opaque bytes — the broker never reads them). The group leader decodes this metadata and applies your weight formula locally:
```
Total weight = 4+2+1 = 7, total partitions = 14
A (weight 4): floor(14 × 4/7) = 8 partitions
B (weight 2): floor(14 × 2/7) = 4 partitions
C (weight 1): remaining 2 partitions
```
The broker requires nothing — all logic lives in the client library's assignor code.

---

## Why the Broker is the Coordinator

### Alternative: Peer-to-Peer

```
Consumers must:
1. Discover each other (service discovery)
   → No central registry: Consumer A starts — who else is in the group?
     Must broadcast "I'm here!" — race condition if C joins 50ms after the broadcast

2. Agree on partition assignment (consensus protocol)
   → A says "I get [0-3], B gets [4-9]"
     B says "I get [0-4], A gets [5-9]"
     Both start processing partition 4 — DUPLICATE PROCESSING
     Requires Raft or Paxos to agree — an entire distributed systems problem per library

3. Detect failures (heartbeats peer-to-peer)
   → A crashes. B and C both think A is dead. They must agree to reassign — back to consensus.
     Network between B and A breaks but A is alive:
       B thinks A is dead, takes A's partitions
       A is alive, still processing same partitions
       → Split-brain

4. Handle split-brain (network partitions)
   → Network splits consumers into two islands:
     Island 1: A, B — elect own leader, assign all 10 partitions to themselves
     Island 2: C, D — elect own leader, assign all 10 partitions to themselves
     All 10 partitions have TWO consumers → duplicate processing, conflicting offsets
     Requires fencing tokens or STONITH to resolve (see below)

Result: Every client library must implement distributed coordination!
```

**Split-brain solutions (general distributed systems):**
- **Fencing tokens:** Every write carries a monotonically increasing token. Storage rejects writes with stale tokens. Kafka's generation ID is exactly this — a consumer with an old generation ID cannot commit offsets.
- **STONITH (Shoot The Other Node In The Head):** Used in database HA clusters (Pacemaker, PostgreSQL HA). When split-brain is detected, a fencing agent physically powers off one node via IPMI/iDRAC — brutal but guarantees only one node runs.
- **Distributed locks (etcd, ZooKeeper):** Consumer acquires a lease on each partition. etcd uses Raft internally — exactly one lock holder at a time. Consumer crash → lease expires → other consumer acquires lock.
- **Kafka's approach:** Avoids peer-to-peer entirely. Single coordinator broker = single source of truth. No disagreement between consumers possible. A consumer that can't reach the coordinator can't commit offsets — effectively fenced by network isolation.

### Kafka's Choice: Broker Coordination

```
Broker is the single source of truth:
  - No split-brain possible (coordinator owns all membership state)
  - Simple client logic (~500 lines vs ~5,000 lines for peer-to-peer)
  - One implementation (in broker) vs N implementations (per language client)
```

**Why "one implementation":** All hard distributed systems logic (timeout detection, generation management, state machine) lives in the broker — written once in Java. Python, Go, C++, .NET clients all speak the same simple wire protocol. No per-language consensus algorithm needed.

---

## Group State Machine

```
Empty
  │
  └─► (JoinGroup received)
      │
      ▼
PreparingRebalance
  │
  └─► (all members joined OR timeout)
      │
      ▼
CompletingRebalance
  │
  └─► (SyncGroup received from all)
      │
      ▼
Stable
  │
  ├─► (member joins/leaves) → PreparingRebalance
  └─► (all members leave) → Dead
```

---

## The Two-Phase Join Protocol

### Phase 1: JoinGroup

```
All members → JoinGroup(groupID, protocols[]) → Coordinator

Coordinator:
  1. Picks first member as "group leader" (client-side leader!)
  2. Collects metadata from all members
  3. Waits for all known members OR timeout
  4. Responds to all with member list

Leader receives: full member list + each member's metadata
Others receive: "you're a follower" (empty member list)
```

**What `protocols[]` contains:**
```
JoinGroup from Consumer-A:
  protocols: [
    {
      name: "cooperative-sticky",     ← assignor name (string, broker treats as opaque label)
      metadata: {
        version: 1,
        topics: ["orders", "payments"],         ← subscriptions
        ownedPartitions: [{topic:"orders", partitions:[0,1,2]}],  ← current assignment (for sticky)
        userData: <bytes>                        ← custom bytes (server weight, rack info, etc.)
      }
    },
    {name: "range", metadata: {...}}   ← fallback assignor
  ]
```

Coordinator picks the **highest-priority assignor name that ALL members list** (intersection). If Consumer-A supports cooperative-sticky but Consumer-B only supports range, all fall back to range. This is how rolling upgrades work — new consumers advertise new assignors but fall back until the whole group upgrades.

**If no common assignor exists:** Coordinator returns `INCONSISTENT_GROUP_PROTOCOL` to all members. The group cannot form. All JoinGroup requests are rejected.

**The "client-side leader" explained:**
- The leader is a **consumer process** (your application) — not a broker
- It has no elevated broker privileges — it's just a regular Kafka client
- It does exactly one thing: run the assignment algorithm locally on the member list, then report results via SyncGroup
- After SyncGroup completes, it goes back to being a normal consumer
- Assignment computation is **entirely local** (no network, uses cached metadata) between receiving JoinGroup response and sending SyncGroup

### Phase 2: SyncGroup

```
Leader:
  1. Runs assignment algorithm locally (in-process, no network call)
     Uses cluster metadata cache (partition counts, topic list) already held in memory
  2. SyncGroup(assignments for ALL members) → Coordinator

Followers:
  SyncGroup(empty assignments) → Coordinator

Coordinator:
  Collects SyncGroup from all members, then distributes each member's slice:
    Consumer-A receives: {partitions:[0,1,2,3]}
    Consumer-B receives: {partitions:[4,5,6]}
    Consumer-C receives: {partitions:[7,8,9]}
```

**Why the coordinator doesn't compute assignments:**
Validation and assignment would require the coordinator to understand every possible assignor's logic, custom metadata formats, and weight schemes. Keeping the coordinator dumb means the protocol is extensible without any broker changes. The trade-off: the coordinator **never validates** assignments — it distributes whatever the leader sends, even irrational ones:
```
Buggy assignor cases:
  Over-assignment: leader assigns partition 0 to both B and C → both fetch it → duplicate processing
  Missing partition: leader forgets partition 3 → nobody consumes it → data accumulates unprocessed
  Non-existent partition: leader assigns partition 99 → consumer gets UNKNOWN_TOPIC_OR_PARTITION from broker
```
The assumption is the leader (your application code) is trusted. A buggy custom assignor produces buggy assignment — the coordinator won't save you.

**Why two phases?**
- Separates "who's in the group" (JoinGroup) from "what each member gets" (SyncGroup)
- Coordinator doesn't need assignment logic
- Clients can implement custom assignors without broker changes

### End-to-End Example

```
Topic "orders": 6 partitions. Three consumers start fresh.

t=0s:    Consumer-A sends JoinGroup(groupId="order-processors", protocols=[...])
         Group state: Empty → PreparingRebalance
         Coordinator picks Consumer-A as leader (first to arrive)
         Coordinator starts rebalance timer (rebalance.timeout.ms=30s)
         Does NOT respond yet — waiting for more members

t=0.5s:  Consumer-B sends JoinGroup → added to pending list
t=1s:    Consumer-C sends JoinGroup → added to pending list

t=30s:   Timer fires (or all known members joined early) → JoinGroup RESPONSES sent:

         To Consumer-A (leader):
           generationId: 1, leaderId: "consumer-A"
           members: [A={topics:["orders"]}, B={topics:["orders"]}, C={topics:["orders"]}]

         To Consumer-B (follower):
           generationId: 1, leaderId: "consumer-A", members: []

         To Consumer-C (follower):
           generationId: 1, leaderId: "consumer-A", members: []

t=30ms:  Consumer-A runs RoundRobin assignor LOCALLY (no network):
           6 partitions / 3 consumers → A:[0,3], B:[1,4], C:[2,5]

         Consumer-A → SyncGroup({A:[0,3], B:[1,4], C:[2,5]})
         Consumer-B → SyncGroup({})   ← empty
         Consumer-C → SyncGroup({})   ← empty

         Coordinator: receives all three, group state → Stable
         Responds to each with their slice:
           A receives: {partitions:[0,3]}
           B receives: {partitions:[1,4]}
           C receives: {partitions:[2,5]}

t=30ms:  Each consumer sends OffsetFetch to coordinator:
           "What was my last committed offset for my assigned partitions?"
         For a fresh group: no entry found → returns -1
         Consumer applies auto.offset.reset (earliest/latest)
         Consumers begin Fetch requests to partition leaders

t=33s:   Consumer-A sends Heartbeat(groupId, generationId=1, memberId="consumer-A")
         Coordinator: last_heartbeat[A] = now → session OK
```

**After rebalance — resuming from committed offset:**
When a partition moves to a new consumer after rebalance, the new consumer sends `OffsetFetch`:
```
Consumer-C just received assignment: [partition 2, partition 5]
Consumer-C → Coordinator: OffsetFetch {("order-processors", "orders", 2), ("orders", 5)}
Coordinator reads __consumer_offsets:
  ("order-processors","orders",2) → 8200   (committed by previous consumer)
  ("order-processors","orders",5) → 4100
Consumer-C starts fetching from 8201 and 4101

Committed offset is group-scoped, not consumer-scoped.
It doesn't matter which physical consumer gets the partition — the group's position is preserved.
```

---

## Stop-the-World Rebalance

```
Group: 1000 consumers, 1000 partitions (stable)
New consumer joins

All 1000 consumers:
  1. Pause processing
  2. Send JoinGroup
  3. Wait for assignment
  4. Resume processing

Result: 5-30 second pause for entire group!
```

**Why this is painful:**
- Rolling deployment of 100 pods = 100 rebalances (each pod restart = LeaveGroup + JoinGroup = 2 triggers)
- Each rebalance pauses the entire group
- No processing during rebalance

---

## Cooperative Sticky Rebalancing (KIP-429)

```
Old (eager) rebalance:
  All consumers revoke ALL partitions → reassign → 100% of partitions pause

New (cooperative) rebalance — TWO rounds:

Round 1 — figure out what needs to move:
  Consumer-C joins. Consumers keep their partitions for now.
  JoinGroup responses: everyone reports ownedPartitions.
  Leader computes target: A:[0,1], B:[3,4,5], C:[2] (balanced)
  SyncGroup DELTA: A must revoke [2], B revokes nothing

Round 2 — assign freed partitions:
  Consumer-A revokes partition 2 (commits offset, stops fetching it)
  All send JoinGroup again with updated ownedPartitions
  Leader assigns freed partition 2 to C
  SyncGroup: C gets [2]

  A continues [0,1] without interruption throughout
  B continues [3,4,5] without interruption throughout
  Only partition 2 paused briefly (A committed, C started)
```

**How the Sticky assignor picks which partitions to give up:**
```
Current: A:[0,1,2,3], B:[4,5,6], C:[] newly joined
Target:  6 partitions / 3 members → 2 each

A has 4, needs 2 → give up 2
B has 3, needs 3 → give up 0 (wait, still need 2 for C)
Actually: C needs 2. Take 1 from A and 1 from B.
  A: gives up [2,3] (highest indices, minimum disruption to stable assignments)
  B: gives up [6]
  C: gains [2,3,6]

Sticky principle: give up the minimum number of partitions,
prefer to give up partitions that maximize the balance with fewest moves.
```

---

## Generation ID: Fencing Zombie Consumers

```
Time 0: Consumer A in generation 5, processes partition 0
Time 1: Consumer A has long GC pause (60s)
Time 2: Group rebalances, generation→6, partition 0→Consumer B
Time 3: Consumer A recovers, tries to commit offset for partition 0

Without generation:
  Consumer A commits offset for partition B now owns → data loss!

With generation:
  Broker: "Your generation (5) != current (6)" → ILLEGAL_GENERATION error
  Consumer A must rejoin group → triggers another rebalance (generation 6→7)
```

**Does this cascade?**
Controlled, not infinite. Rebalance from A being evicted (gen 5→6) is one event. A's rejoin triggers one more (gen 6→7). A stops rejoining once it has a valid assignment. With cooperative rebalancing, these additional rebalances don't stop B and C from processing — only affected partitions pause.

**How generation ID is stored:**
```go
// Coordinator in-memory state (coordinator/group.go):
type Group struct {
    ID         string
    State      GroupState
    Generation int32   ← incremented every time a rebalance starts
    Members    map[string]*Member
    LeaderID   string
}
```
Per-group, not global. Group "analytics" has generation 15, group "billing" has generation 3. The generation is also embedded in offset commit records — on coordinator restart, it reconstructs the last known generation by reading `__consumer_offsets`.

---

## Session Timeout vs Heartbeat Interval

**Configuration:**
```
session.timeout.ms   = 45000 (45s)  ← coordinator's patience: how long to wait before declaring dead
heartbeat.interval.ms = 3000 (3s)   ← consumer's duty: how often to send "I'm alive"

Rule: heartbeat.interval ≤ session.timeout / 3
```

**They solve different problems:**
```
heartbeat.interval.ms = how often the consumer SENDS a heartbeat (consumer's action)
session.timeout.ms    = how long the coordinator WAITS before declaring dead (coordinator's threshold)

Timeline: consumer crashes at t=9s
  t=9s:  Consumer dies (no more heartbeats sent)
  t=12s: Coordinator: last heartbeat 3s ago → fine
  t=27s: Coordinator: last heartbeat 18s ago → fine
  t=54s: Coordinator: last heartbeat 45s ago → DEAD → rebalance
```

**Why the /3 rule:**
```
With heartbeat.interval=30s, session.timeout=45s:
  One network-delayed heartbeat arrives 31s late
  Next heartbeat would be at t=60s — already past 45s session timeout
  Consumer declared dead due to ONE delayed heartbeat → false positive rebalance

With /3 rule (interval=15s, timeout=45s):
  3 heartbeat slots fit in the session window
  Consumer needs to MISS 3 consecutive heartbeats before being declared dead
  Tolerates network jitter, brief GC pauses, clock skew
```

**Why not set session.timeout very low?**
```
session.timeout.ms=1000, heartbeat.interval.ms=333ms:
  Any GC pause > 1s = false positive rebalance
  Any network hiccup = false positive rebalance
  Production JVM full GC can pause 10–15s → constant rebalancing
```

Default 45s tolerates typical JVM full GC pauses. For low-latency setups with predictable GC, 10–15s is common.

---

## Static Membership (`group.instance.id`)

### The Pod Restart Problem

```
Without static membership (dynamic default):
  Each process start → coordinator assigns random memberId = "consumer-A-abc123" (UUID)
  Process restarts → new UUID "consumer-A-xyz789"
  Coordinator sees "abc123" dead + "xyz789" new member → 2 rebalances per restart
  Rolling 100 pods = 200 rebalance triggers

With static membership:
  Consumer config: group.instance.id = "pod-7"  (set in application config)
  Process restarts with same instanceId="pod-7"
  Coordinator: "pod-7? I know this instance. Last seen 10s ago < 45s session.timeout"
  → No rebalance. Restore previous assignment immediately.
  Rolling 100 pods = 0 rebalances (as long as each pod restarts within session.timeout)
```

**What "restores previous assignment" means — the full mechanism:**
```
Before crash:
  pod-7 owned partitions [4, 5]
  Coordinator in-memory state:
    Members["pod-7"] = {memberId:"abc123", instanceId:"pod-7", assignment:[4,5], lastHeartbeat:T}

Pod-7 crashes, restarts in 10s (session.timeout=45s, so within window):
  pod-7 sends JoinGroup(instanceId="pod-7")
  Coordinator: found instanceId="pod-7", evicted? no (10s < 45s) → reconnect
  Coordinator responds with SyncGroup: {assignment:[4,5]}  ← same assignment restored
  pod-7 sends OffsetFetch for partitions [4,5]
  Coordinator returns last committed offset → pod-7 resumes from where it left off

Pod-7 crashes, restarts in 60s (session.timeout=45s → MISSED window):
  At t=45s: coordinator evicted pod-7, triggered rebalance, partitions [4,5] reassigned to pod-8
  At t=60s: pod-7 sends JoinGroup(instanceId="pod-7")
  Coordinator: found pod-7, but it was evicted → treat as new member → triggers rebalance
```

**`group.instance.id` is a consumer-side config** — set by the application, not the broker. Only the coordinator broker (the one hosting the relevant `__consumer_offsets` partition) stores the instanceId → assignment mapping in its in-memory group state. Other brokers don't have this state. If the coordinator broker fails, the new coordinator rebuilds group state from the `__consumer_offsets` log.

**Requirement:** Must reconnect within `session.timeout.ms`. Set `session.timeout.ms` high enough to cover worst-case restart time (e.g., 300s for pods that may take 2-3 minutes to restart after pulling a new image).

---

## What We Built in Phase 6

- `coordinator/group.go`: Group state machine
- `coordinator/coordinator.go`: Group coordinator with session timeout checker
- `protocol/api/group.go`: JoinGroup, SyncGroup, Heartbeat, LeaveGroup APIs
- `broker/handler.go`: Consumer group protocol handlers

**Test it:**
```bash
# Start broker
go run cmd/broker/main.go

# Start consumer group member
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic test --group my-group --from-beginning

# Start another member (same group)
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic test --group my-group --from-beginning

# Observe: partitions divided between consumers!
```

**Next:** Phase 7 adds replication and metadata management.
