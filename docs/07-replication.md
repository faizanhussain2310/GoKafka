# Phase 7: Replication — Data Durability & High Availability

## Overview

This document explains Kafka's replication model — how partitions are replicated across brokers, the ISR concept, and why Kafka uses ISR instead of majority quorum.

---

## The Replication Model

```
Partition 0 (replication.factor = 3):

Broker 1: Leader replica   ← 1 of the 3 total copies (serves reads & writes)
Broker 2: Follower replica ← 2 of the 3 total copies (replicates from leader)
Broker 3: Follower replica ← 3 of the 3 total copies (replicates from leader)

All client requests → Leader
Followers fetch from leader (same Fetch API as consumers)
```

**replication.factor = N means N total copies (1 leader + N-1 followers).** The leader IS one of the N replicas — it's the replica currently serving reads and writes. "2 followers + 1 leader = 3 replicas total" is the correct reading of RF=3.

---

## Log End Offset (LEO) vs High Watermark (HW)

### Definitions

**LEO (Log End Offset):**
- The offset of the NEXT record to be written
- Each replica has its own LEO

**HW (High Watermark):**
- The offset up to which ALL ISR members have data
- Consumers can only read up to HW

### Example

```
Leader:     [0][1][2][3][4][5]  LEO=6
Follower A: [0][1][2][3][4]     LEO=5
Follower B: [0][1][2][3]         LEO=4

HW = min(LEO of all ISR members) = 4

Consumers can read: offsets 0-3
Consumers cannot read: offsets 4-5 (uncommitted — not yet on all ISR members)
```

**Why this matters:** If leader crashes at LEO=6, follower B becomes leader at LEO=4. Offsets 4-5 are lost, but no consumer saw them → consistent state.

---

## In-Sync Replicas (ISR)

**Definition:** Replicas that are "caught up" within `replica.lag.time.max.ms` (default 30s)

**ISR membership is determined by Fetch activity — the Fetch request itself IS the liveness signal:**
```
Follower's replication loop:
  while true:
    Fetch(partition=0, fetchOffset=myLEO, maxWaitMs=500) → leader
    leader records: follower.lastFetchTime = now
    leader: has new records? → return them; no new records? → hold for 500ms (long-poll)

Follower fully caught up (nothing new to fetch):
  Still sends Fetch every 500ms (gets empty response)
  lastFetchTime updated every 500ms → stays in ISR

Follower dies or network breaks:
  No Fetch arrives for 30s → leader removes follower from ISR
```

**This is different from consumer heartbeats:**

| | Consumer Heartbeat | ISR / Follower Fetch |
|---|---|---|
| Who sends it | Consumer application | Follower broker |
| What it does | Proves consumer alive to group coordinator | Replicates data AND proves replica is caught up |
| Protocol | Dedicated `Heartbeat` API (no data) | Standard `Fetch` API (carries actual records) |
| Tracked by | Group Coordinator | Partition Leader |
| Timeout config | `session.timeout.ms` (45s) | `replica.lag.time.max.ms` (30s) |
| On timeout | Consumer removed from group → rebalance | Replica removed from ISR |

**ISR checking is timer-based, not request-triggered:**
```
Leader's ReplicaManager runs a background thread continuously:

  for each follower in assignedReplicas:
    timeSinceLastFetch = now - follower.lastFetchTime
    if timeSinceLastFetch > replica.lag.time.max.ms (30s):
      if follower IN ISR:
        removeFromISR(follower)
        notifyController("ISR shrunk: partition 0, removed Broker3")
    else:
      if follower NOT in ISR AND follower.LEO >= leader.HW:
        addToISR(follower)
        notifyController("ISR expanded: partition 0, added Broker3")

The leader does not wait for a producer request to check — it checks continuously.
```

**Dynamic membership:** ISR shrinks/grows as followers lag/catch-up

---

## ISR vs Majority Quorum

### Majority Quorum (Raft/Paxos)

```
RF=3: Need 2/3 acks → tolerate 1 failure
RF=5: Need 3/5 acks → tolerate 2 failures

Fixed quorum: Always need majority
```

### ISR (Kafka)

```
RF=3, min.insync.replicas=2:
  ISR={leader, follower1, follower2} → need 3/3
  Follower2 lags out → ISR={leader, follower1} → need 2/2
  Follower1 lags out → ISR={leader} → REJECT writes (below min ISR)

Dynamic quorum: ISR adjusts to available replicas
```

**Trade-off:** Kafka trades strict quorum for higher availability

### RF vs min.insync.replicas — How They Relate

```
RF = how many total copies exist (fault tolerance ceiling)
min.insync.replicas = minimum live copies required to accept writes (availability floor)
Only applies to acks=all (-1). Completely ignored for acks=0 or acks=1.

RF=3, min.insync.replicas=2, acks=all:

  Normal (3 healthy brokers):
    ISR = {leader, follower1, follower2}
    Writes succeed → can lose 1 broker with no data loss

  One broker dies:
    ISR = {leader, follower1} → exactly min.insync.replicas
    Writes still succeed

  Second broker dies (only leader left):
    ISR = {leader} → 1 < min.insync.replicas=2
    Leader returns: NOT_ENOUGH_REPLICAS error
    Writes FAIL — better to reject than silently lose data

  Reads (Fetch): still work — leader is alive and has all committed data up to HW

  Data recovers when: follower restarts, replicates from leader, rejoins ISR
```

**What "dies" means — broker down vs data loss:**
```
"Broker dies" = broker PROCESS stopped (OS crash, OOM kill, power failure)
The data on disk is usually still there.

Committed records (offset 0–99): safely on disk ✓
  → Acknowledged to producers (ISR confirmed writes)
  → Survive any broker crash — disk is persistent
  → Recovered automatically when broker restarts

Uncommitted records (offset 100–105):
  → Written by leader locally but NOT yet replicated to ISR
  → NOT acknowledged to any producer yet
  → These are "lost" in the acks=1 data loss scenario:
      Leader wrote offset 100, sent ack to producer (acks=1)
      Leader crashes before follower replicates offset 100
      New leader doesn't have offset 100 → cluster truncates it on recovery
      Producer thinks it was committed — it wasn't

True permanent data loss only happens if:
  - Disk physically fails (hardware failure)
  - Unclean leader election elects a lagging replica (see below)
  - All ISR members die and data was never fully replicated
```

**Rule of thumb:**
```
min.insync.replicas = RF/2 + 1  (majority quorum equivalent)
  RF=3 → min.insync.replicas=2 ✓
  RF=5 → min.insync.replicas=3 ✓
```

---

## Leader Epoch: Preventing Zombie Leader

### The Bug (Pre-0.11)

```
T=0: Leader A writes offset 100
T=1: Follower B fetches offset 100, HW→100
T=2: Leader A crashes
T=3: Follower B becomes leader (epoch 1)
T=4: Follower B crashes (before writing new data)
T=5: Leader A recovers, still thinks it's leader (epoch 0)

Result: A and B diverged at offset 100!
```

### The Fix: Leader Epoch

**The `partitionLeaderEpoch` field is stamped by the leader when it first appends a batch.** Followers replicate bytes verbatim — they never modify this field. Every record in every replica carries the epoch of the leader that originally wrote it.

```
Producer sends RecordBatch (epoch field = 0 as placeholder)
Leader stamps: partitionLeaderEpoch = current leader epoch (e.g., 2)
Appends to its log → followers replicate exact same bytes (epoch=2 preserved)

After leader election:
  New leader (epoch 3) stamps all new records with epoch=3
  Old records in the log still show epoch=2 (unchanged on disk)
```

**The epoch is controlled by the Controller:**
```
Controller tracks: Partition 0 → leaderEpoch=2

Broker1 (leader) crashes:
  Controller increments epoch: 2 → 3
  Controller sends LeaderAndIsr to Broker2: {epoch:3, leader:Broker2}

Broker1 recovers:
  Broker1 contacts controller: "I think I'm leader at epoch 2"
  Controller: "Current epoch is 3, you are a follower"
  Broker1 sends OffsetForLeaderEpoch to Broker2:
    "What was the last offset written at epoch 2?"
  Broker2: "Epoch 2 ended at offset 99"
  Broker1: truncates its log — removes only offsets 100+ (the diverged tail)
           offsets 0–99 are kept intact (committed, same on both brokers)
           becomes follower under Broker2, replicates 100+ from Broker2

Epoch is per-partition (partition 0 at epoch 5, partition 1 at epoch 1).
Stored in __cluster_metadata (KRaft) or ZooKeeper (legacy) and embedded in each RecordBatch on disk.
```

**Truncation only removes the diverged tail — not the full log:**
```
Broker1's log before truncation:
  offsets 0–99:  intact ✓ (committed, replicated, same on Broker2)
  offset 100:    DIVERGED — written by Broker1 as old leader but never acknowledged
                 Broker2 (new leader) doesn't have it → cluster's source of truth says it's gone

Broker1 truncates: removes ONLY offset 100 onward
  offsets 0–99: untouched
  offset 100+: removed (unreachable past new LEO checkpoint)
  Disk space reclaimed on next segment compaction
```

---

## Preferred Replica and Auto Leader Rebalance

**At topic creation, the controller assigns replicas with deliberate ordering:**
```
Topic: 3 partitions, RF=3, 3 brokers

Partition 0: replicas=[Broker1, Broker2, Broker3]  ← Broker1 is preferred leader
Partition 1: replicas=[Broker2, Broker3, Broker1]  ← Broker2 is preferred leader
Partition 2: replicas=[Broker3, Broker1, Broker2]  ← Broker3 is preferred leader

Each broker leads exactly one partition → load balanced at creation time
```

**After a failure, leadership shifts to a non-preferred broker:**
```
Broker1 dies:
  Controller: ISR for partition 0 = {Broker2, Broker3}
  Controller elects Broker2 as new leader (next in replica list after Broker1)
  Now Broker2 leads partitions 0 AND 1 → double traffic → unbalanced
```

**Broker1 recovers + auto rebalance:**
```
Broker1 restarts:
  Starts as follower, replicates from Broker2
  Catches up (LEO matches Broker2's HW) → rejoins ISR

auto.leader.rebalance.enable=true (default):
  Background thread runs every leader.imbalance.check.interval.seconds (default 300s)
  Checks: is every partition led by its preferred replica?
    Partition 0: preferred=Broker1, current=Broker2 → IMBALANCED
    leader.imbalance.per.broker.percentage (default 10%):
      If >10% of a broker's partitions are non-preferred → trigger election

  Triggers PreferredLeaderElection for partition 0:
    Prerequisite: Broker1 MUST be in ISR (has all committed data already)
    Controller sends LeaderAndIsr to Broker1: "You are now leader, epoch 3"
    Partition 0: leader=Broker1 → balanced again

"No data movement needed":
  Broker1 already has all data (it replicated it as follower)
  Leader switch = only metadata change (controller updates leader=Broker1)
  No bytes transferred — completes in milliseconds
  vs. full partition reassignment (adding new broker): physically copies GBs of data
```

---

## Unclean Leader Election

**Config:** `unclean.leader.election.enable`

**Default: false**
```
Scenario: All ISR members dead (including the leader)
  ISR = {} → no safe leader candidate exists
  Partition goes OFFLINE
  Produce: LEADER_NOT_AVAILABLE error
  Fetch: LEADER_NOT_AVAILABLE error
  Waits until at least one ISR member recovers
  Sacrifices availability for consistency — no data loss
```

**If true:**
```
All ISR dead → controller looks at full replica list for any alive broker
Multiple alive out-of-sync replicas? → pick the one with highest LEO (minimum data loss)

Example:
  Full replica list: [Broker1(dead), Broker2(LEO=85), Broker3(LEO=70)]
  ISR was {Broker1} — all ISR dead
  Alive out-of-sync: Broker2 (LEO=85), Broker3 (LEO=70)
  Controller elects Broker2: loses offsets 86–100 (15 records)
  vs Broker3 would lose offsets 71–100 (30 records) — Broker2 minimizes loss

  No sophisticated algorithm — just: pick alive replica with highest LEO
  Use only when availability > consistency (metrics pipelines, log aggregation)
  NEVER for financial data, inventory, or anything requiring consistency
```

---

## What We Built (Simplified Single-Node)

In our single-broker implementation:
- All partitions have leader = this broker
- No actual replication (RF=1 effectively)
- ISR = [this broker]
- HW = LEO (no followers to wait for)

**Full multi-broker replication** would require:
- Broker discovery and cluster formation
- Partition replica assignment
- Follower fetch loops
- ISR tracking and HW advancement
- Controller election

---

## Documentation: Phase 7

This phase documents the concepts but our implementation remains single-node. A production multi-broker implementation would add:

1. **Cluster Formation:** Brokers discover each other
2. **Replica Assignment:** Partitions distributed across brokers
3. **Follower Replication:** Background goroutines fetching from leaders
4. **ISR Management:** Track follower lag, update ISR
5. **Controller:** Elect one broker as controller for metadata management

**Next:** Phase 8 adds production hardening (logging, metrics, config, tooling).
