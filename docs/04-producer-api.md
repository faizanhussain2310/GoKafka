# Phase 4: Producer API — Writing Data to Kafka

## Overview

This document explains Kafka's Producer API — how clients write records, the three `acks` levels, batching, compression, and idempotence/exactly-once semantics.

---

## The Producer's Job

A Kafka producer performs this workflow:

```
1. Serialize record (key + value → bytes)
2. Choose partition (via key hash or explicit assignment)
3. Batch records together (wait for more records or timeout)
4. Compress batch (optional: GZIP/Snappy/LZ4/ZSTD)
5. Send Produce request to partition leader
6. Handle acknowledgment or error
7. Retry on retriable errors
```

**Steps 1–4 happen entirely in-process** in the client library before any network call. The `RecordAccumulator` buffers records by partition into `ProducerBatch` objects. Only step 5 touches the network — the OS `write()` syscall sends the already-serialized bytes.

---

## Batching: The Throughput Multiplier

### Without Batching
```
Record 1 → TCP packet → broker write → disk fsync candidate
Record 2 → TCP packet → broker write → disk fsync candidate
Record 3 → TCP packet → broker write → disk fsync candidate

Result: 3 network round-trips, 3 disk writes, high latency
```

### With Batching
```
Record 1 ┐
Record 2 ├─► Wait (linger.ms) → Batch → TCP packet → broker → single sequential write
Record 3 ┘

Result: 1 network round-trip, 1 disk write, 3x lower latency
```

### Configuration

**`linger.ms`** (default 0): The batch timeout. The producer waits up to this duration for more records before sending.
```
t=0ms:   Record 1 arrives → starts timer
t=1ms:   Record 2 arrives → added to same batch
t=5ms:   linger.ms expires → batch sent (Records 1+2 together)

Without linger.ms: Record 1 sent at t=0ms, Record 2 sent at t=1ms (2 round-trips)
With linger.ms=5:  Both sent at t=5ms (1 round-trip, +5ms worst-case latency)
```
The "3x lower latency" in the diagram above refers to **amortized per-message latency** — one round-trip shared across N records is far lower per record than N round-trips.

**`batch.size`** (default 16 KB): Maximum bytes per batch. If the batch fills before `linger.ms` expires, it's sent immediately. Larger batches compress better but hold more data in memory.

**`buffer.memory`** (default 32 MB): Total memory the `RecordAccumulator` can use. If all partitions' batches fill this pool, `producer.send()` blocks for `max.block.ms` then throws `BufferExhaustedException`. This is "memory pressure" — not OOM, just back-pressure.

**Real-world example:**
```
Without batching: 1000 records/sec
linger.ms=5: 50,000 records/sec (50x improvement!)
Latency cost: +5ms average
```

---

## The Three `acks` Levels

### `acks=0` (Fire-and-Forget)

```
Producer → [Send] → Leader
           └─────────────┐
Producer continues         (no wait for response)
```

**Pros:** Maximum throughput (no waiting)  
**Cons:** Data loss on any broker failure  
**Use case:** Metrics, logs where occasional loss is acceptable

### `acks=1` (Leader Acknowledgment)

```
Producer → [Send] → Leader writes to log
                    Leader → [Ack] → Producer

Followers replicate asynchronously
```

**The silent data loss scenario:**
```
Time 0: Leader writes offset 100, sends ack to producer
Time 1: Leader crashes BEFORE followers replicate offset 100
Time 2: Follower becomes new leader (has offsets 0-99)
Time 3: Offset 100 is permanently lost

Producer thinks write succeeded (got ack), but data is gone!
```

**Use case:** Default for most applications (balance speed/durability)

### `acks=all` / `acks=-1` (ISR Acknowledgment)

```
Producer → [Send] → Leader writes
                    Leader waits for ALL ISR members to write
                    All ISR ack → Leader → [Ack] → Producer
```

**Safety valve: `min.insync.replicas=2`:**
```
If ISR = {leader} (only 1 replica), broker returns NOT_ENOUGH_REPLICAS
Writes fail rather than silently losing data when under-replicated
```

**Use case:** Financial transactions, critical data

**ISR replica lag threshold:** A replica is removed from ISR if it hasn't fetched from the leader within `replica.lag.time.max.ms` (default 30s). This is **time-based, not byte-based** — a slow replica that keeps fetching stays in ISR; one that stops fetching entirely gets removed.

---

## At-Least-Once Delivery (Default)

**Scenario:**
```
Producer sends record
Broker writes record successfully
Ack is lost in network
Producer times out, retries
Broker writes record AGAIN (duplicate!)
```

**Result:** Record appears twice in the log  
**Why this is the default:** Durability > deduplication

---

## Idempotent Producer (`enable.idempotence=true`)

### The Mechanism

**PID assignment:** The broker assigns a PID once, at producer startup, via an `InitProducerIdRequest`. This is a single network round-trip before any records are sent. The PID lives in memory — it's lost on process restart.

Each batch carries `(PID, ProducerEpoch, BaseSequence)`.

```
Batch 1: PID=42, Epoch=1, Seq=0  ← First batch
Batch 2: PID=42, Epoch=1, Seq=1  ← Second batch
Batch 2 (retry): PID=42, Epoch=1, Seq=1  ← Duplicate detected!
```

**Broker deduplication:**
```go
if seenBefore(PID, epoch, seq) {
    return ackWithoutWrite() // Already have this batch
}
```

**Guarantees:** Exactly-once per partition within a single producer session

**Limitations (concrete failure cases):**
1. **Producer restarts:** New PID assigned → broker can't match old PID → no deduplication → retried records written again as duplicates
2. **Cross-partition non-atomicity:** Producer sends to partition A (succeeds) and partition B (fails). No rollback — partition A has the record, partition B doesn't. Inconsistent state.
3. **Multiple producers, same partition:** Two producers with different PIDs writing the same logical record — both writes go through, broker deduplicates only within a single PID

---

## Exactly-Once Semantics (EOS)

### The Full Picture

**Problem idempotent producer doesn't solve:**
- Producer restarts → new PID → broker can't deduplicate across restarts
- Multi-partition writes → partial success → inconsistency

**Solution: Transactional API**

```
Producer config: transactional.id="my-app-instance-1"

producer.initTransactions()  // Get persistent PID
producer.beginTransaction()
producer.send(topic1, record1)
producer.send(topic2, record2)
producer.commitTransaction() // Atomic commit across partitions
```

**Full transaction network flow:**
```
1. FindCoordinator      → locate transaction coordinator (broker hosting __transaction_state partition)
2. InitProducerId       → get persistent PID tied to transactional.id (survives restarts)
3. AddPartitionsToTxn  → register which partitions this transaction will touch
4. Produce             → write records to each partition (normal Produce requests)
5. EndTxn(COMMIT)      → coordinator writes COMMIT marker to __transaction_state
6. WriteTxnMarkers     → coordinator tells each partition leader to write COMMIT marker
   Consumers with READ_COMMITTED isolation skip records with no COMMIT marker
```

### Concrete Example: Order Processing

**Scenario:** An order app reads from `orders`, deducts from `inventory`, writes to `completed-orders` — all atomically.

```
Step 1: FindCoordinator
  Producer → any broker: "Who owns 'order-processor-instance-1'?"
  hash("order-processor-instance-1") % 50 = partition 7 of __transaction_state
  Response: "Broker 3 is your transaction coordinator"

Step 2: InitProducerId
  Producer → Broker3: "I am 'order-processor-instance-1'"
  Broker3 looks up __transaction_state → PID=100, Epoch=0 (stored, survives restarts)
  Response: PID=100, Epoch=0

Step 3: beginTransaction() — LOCAL ONLY, no network call
  Producer sets an in-memory flag: "I am in a transaction"

Step 4: AddPartitionsToTxn
  Producer → Broker3: "PID=100 Epoch=0 will write to: [inventory-p0, completed-orders-p0]"
  Broker3 logs this in __transaction_state

Step 5: Produce (normal Produce requests, transactionalId set in header)
  Producer → Broker1: write {item: "widget", delta: -1} to inventory-p0
  Producer → Broker2: write {orderId: "abc", status: "done"} to completed-orders-p0
  Both brokers write the records but mark them "uncommitted"
  read_committed consumers cannot see them yet

Step 6: EndTxn(COMMIT)
  Producer → Broker3: "Commit PID=100 Epoch=0"
  Broker3 writes COMMIT to __transaction_state (durable)
  Broker3 → Broker1: "Write COMMIT marker to inventory-p0 for PID=100"
  Broker3 → Broker2: "Write COMMIT marker to completed-orders-p0 for PID=100"
  Both partition logs now have a COMMIT marker — records become visible
```

**What the partition log looks like:**
```
inventory-p0:
  offset 50: RECORD {delta: -1, PID=100}   ← uncommitted until marker arrives
  offset 51: COMMIT marker (PID=100)        ← offset 50 now visible to read_committed

completed-orders-p0:
  offset 30: RECORD {orderId: abc, PID=100}
  offset 31: COMMIT marker (PID=100)
```

**If aborted instead:**
```
inventory-p0:
  offset 50: RECORD {delta: -1, PID=100}   ← written to disk
  offset 51: ABORT marker (PID=100)         ← offset 50 hidden forever, never shown to consumers
```
Records are never deleted from disk on abort — they're just permanently skipped by `read_committed` consumers.

### transactional.id → Persistent PID and ProducerEpoch

The mapping lives in `__transaction_state` (a compacted topic, 50 partitions by default):
```
Key:   "order-processor-instance-1"
Value: {PID: 100, Epoch: 2, State: "Complete", partitions: [...]}
```

**The PID is the same across every restart — only the epoch increments:**
```
First start:   InitProducerId → no record found → generate PID=100, Epoch=0 → store it
First restart: InitProducerId → found {PID=100, Epoch=0} → bump to Epoch=1 → return PID=100, Epoch=1
Second restart:                                                                 PID=100, Epoch=2
```

**ProducerEpoch fences zombie producers:**
```
t=0: Producer A (Epoch=1) writes to partition 0, then freezes (GC pause)
t=1: Ops restarts the service → Producer B calls InitProducerId
     Coordinator bumps epoch → PID=100, Epoch=2 returned to Producer B
     Coordinator also ABORTS any open transaction from Epoch=1 (cleans up zombie's work)
t=2: Producer A unfreezes, tries to send: PID=100, Epoch=1, Seq=5
     Broker rejects: InvalidProducerEpoch (current epoch is 2)
     Producer A throws FencedProducerException — stops itself
t=3: Producer B continues cleanly with Epoch=2
```

### Isolation Levels and What Each Sees

Kafka has exactly two isolation levels:

| Isolation Level | Sees | Skips |
|---|---|---|
| `read_uncommitted` (default) | All records immediately | Nothing |
| `read_committed` | Only committed records | Uncommitted + aborted records |

**Concrete log state:**
```
inventory-p0 log:
  offset 0:  RECORD (non-transactional, plain write)
  offset 1:  RECORD (PID=100) ← Transaction A, still open (not committed)
  offset 2:  RECORD (PID=102) ← Transaction C, will be aborted
  offset 3:  ABORT marker (PID=102)
  offset 4:  RECORD (PID=101) ← Transaction B
  offset 5:  COMMIT marker (PID=101)
  offset 6:  RECORD (PID=100) ← Transaction A, still open

  LSO (Last Stable Offset) = 1  ← oldest open transaction starts here
```

**read_uncommitted consumer sees:**
```
offsets 0, 1, 2, 4, 6
(COMMIT/ABORT markers are filtered out as internal records, but all data records shown)
Exposed to aborted data (offset 2) and uncommitted data (offsets 1, 6)
```

**read_committed consumer sees:**
```
Blocked at LSO=1 — cannot advance past the oldest open transaction
Currently sees: offset 0 only

After Transaction A commits (COMMIT marker at offset 7):
  LSO advances past offset 7
  Now sees: offset 0, offset 4, offset 6
  Permanently skips: offset 2 (aborted), markers at 3 and 5 and 7 (internal)
```

**Key rule:** `read_committed` consumers never read past the LSO. If a long-running transaction holds the LSO at offset 1, consumers are stuck at offset 0 even if 10,000 other committed records exist at higher offsets.

**vs. MVCC (database transactions):** Kafka transactions are simpler — no row-level versions, no conflict detection. A Kafka "transaction" is just: write records, then write a COMMIT or ABORT marker. There's no serializability between concurrent Kafka transactions — two producers can interleave writes to the same partition freely.

**Use case:** Stream processing (read from Kafka, write to Kafka atomically)

---

## Compression

### Per-Codec Trade-offs

**GZIP:**
```
Compression ratio: ~70% (100 KB → 30 KB)
CPU cost: High (5-10ms per batch)
Use when: Cross-region, bandwidth is bottleneck
```

**Snappy:**
```
Compression ratio: ~50% (100 KB → 50 KB)
CPU cost: Low (1-2ms per batch)
Use when: Intra-datacenter, good default
```

**LZ4:**
```
Compression ratio: ~45% (100 KB → 55 KB)
CPU cost: Very low
Decompression: Fastest (consumers benefit most)
Use when: Latency-sensitive pipelines
```

**ZSTD (Kafka 2.1+):**
```
Compression ratio: ~65% (100 KB → 35 KB)
CPU cost: Medium
Use when: Modern deployments, best overall balance
```

### Batching + Compression Synergy

```
Small batch (1 KB): Compression saves ~200 bytes
Large batch (100 KB): Compression saves ~50 KB

Larger batches compress better!
Set linger.ms > 0 to accumulate larger batches.
```

**Why larger batches compress better:** Compression algorithms (LZ4, ZSTD, etc.) find repeated patterns across the entire batch and store back-references. If record 1 has the string `"user_id"` and record 2 also has `"user_id"`, the compressor encodes the second occurrence as a pointer back to the first. A tiny 1-record batch has nothing to back-reference. A 1000-record batch with similar schemas has enormous redundancy to exploit. Additionally, the Huffman coding tables built at compression-start are amortized across more bytes — the fixed overhead per batch becomes negligible.

---

## The Produce Request Wire Format (API v3+)

```
[transactionalId] (nullable string, v3+)
  → null for non-transactional; set to transactional.id for transactional producers
[acks] (int16: 0, 1, or -1)
  → -1 is wire encoding for acks=all
[timeoutMs] (int32)
  → broker-side deadline: if broker can't get ISR acks within this window, it returns TIMEOUT
  → NOT the client's request timeout — the client has its own separate delivery.timeout.ms
[topics array]
  [topic name] (string)
  [partitions array]
    [partition index] (int32)
    [record set] (raw RecordBatch bytes)

Response:
[topics array]
  [topic name]
  [partitions array]
    [partition index]
    [error code]
    [base offset] (int64)
      → offset assigned to the FIRST record in this batch; subsequent records are base+1, base+2, ...
    [log append time] (int64, v2+)
      → wall-clock ms when broker appended the batch (useful for lag monitoring)
```

### End-to-End Produce Example

**Setup:**
```
Topic: "orders", Partition 0
Current log state: offsets 0–49 already written (50 records exist)
Producer config: acks=-1, timeoutMs=5000, linger.ms=5, batch.size=16384
ISR: [Broker1 (leader), Broker2, Broker3]
```

**Step 1: Producer accumulates records (in RecordAccumulator, no network yet)**
```
t=0ms:  producer.send({orderId: "A1", amount: 99.00})  → buffered in batch for partition 0
t=2ms:  producer.send({orderId: "A2", amount: 45.50})  → appended to same batch
t=4ms:  producer.send({orderId: "A3", amount: 120.00}) → appended to same batch
t=5ms:  linger.ms expires → Sender thread picks up the batch → serializes to wire
```

**Step 2: Produce request sent to Broker1 (partition 0 leader)**
```
transactionalId: null          (non-transactional producer)
acks:            -1            (wait for all ISR)
timeoutMs:       5000          (broker has 5 seconds to get ISR acks)
topics:
  topic: "orders"
  partitions:
    partitionIndex: 0
    recordSet:
      RecordBatch {
        baseOffset:      0     (placeholder — broker will overwrite with real offset)
        magic:           2
        compression:     NONE
        records: [
          {offsetDelta:0, key:"A1", value:{orderId:"A1", amount:99.00}}
          {offsetDelta:1, key:"A2", value:{orderId:"A2", amount:45.50}}
          {offsetDelta:2, key:"A3", value:{orderId:"A3", amount:120.00}}
        ]
      }
```

**Step 3: Broker1 processes the request**
```
t=5ms:   Broker1 receives request
         Validates: topic exists? partition 0 exists? I am the leader? → yes
         Assigns offsets: batch starts at current highWatermark = 50
           orderId A1 → offset 50
           orderId A2 → offset 51
           orderId A3 → offset 52
         Overwrites baseOffset in RecordBatch header: 0 → 50
         Appends RecordBatch bytes to partition 0 segment file (sequential disk write)
         Does NOT ack yet (acks=-1, must wait for ISR)

t=5ms:   Broker2 and Broker3 are replicating:
           They periodically send Fetch requests to Broker1 (as followers)
           Broker1 responds with the new batch (offsets 50–52)
           Broker2 writes to its replica of partition 0
           Broker3 writes to its replica of partition 0
           Both send acknowledgement to Broker1: "I have offset 52"

t=7ms:   Broker1: all ISR members (Broker2, Broker3) have confirmed offset 52
         highWatermark advances from 50 → 53
         NOW sends Produce response to producer
```

**Step 4: Produce response**
```
topics:
  topic: "orders"
  partitions:
    partitionIndex: 0
    errorCode:      0          (success)
    baseOffset:     50         (first record of this batch got offset 50)
    logAppendTime:  1711929600123  (wall-clock ms when broker appended)
```

**Step 5: Producer receives response**
```
Producer's RecordMetadata callback fires for each record:
  A1 → {topic:"orders", partition:0, offset:50, timestamp:1711929600123}
  A2 → {topic:"orders", partition:0, offset:51, timestamp:1711929600123}
  A3 → {topic:"orders", partition:0, offset:52, timestamp:1711929600123}
```

**What happens on timeoutMs breach (Scenario: Broker3 is slow):**
```
t=5ms:   Broker1 appends, waits for ISR acks
t=5010ms: timeoutMs=5000 exceeded, Broker3 hasn't responded
           Broker1 returns error response: errorCode=REQUEST_TIMED_OUT
           Producer: delivery.timeout.ms not yet exceeded → retries
           Retry sends same batch with same PID/Epoch/Seq (idempotent dedup if enabled)
```

---

## What We Built in Phase 4

- `protocol/api/produce.go`: Produce request/response
- `protocol/api/list_offsets.go`: ListOffsets request/response
- `broker/handler.go`: Produce and ListOffsets handlers
- Actual record writing to partition logs
- Base offset tracking and response

**Test it:**
```bash
# Start broker
go run cmd/broker/main.go --data-dir ./test-data

# Produce records (using kafka-console-producer)
echo "test message" | kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic test

# Check offsets
kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic test
```

**Next:** Phase 5 adds Fetch API so consumers can read these records.
