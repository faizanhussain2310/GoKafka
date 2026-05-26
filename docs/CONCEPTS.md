# Kafka Concepts

Deep-dives into thirteen concepts that recur throughout the codebase.

---

## 1. Delivery Semantics: At-Least-Once, At-Most-Once, Exactly-Once

These are guarantees about how many times a message is delivered to a consumer
in the presence of failures (crashes, network partitions, retries).

### At-Most-Once

The producer sends a message and does **not** retry on failure.  If the broker
crashes before writing the message, it is lost.  The consumer commits its offset
**before** processing the message, so a consumer crash after committing but
before processing loses that message too.

```
Producer ──sends──► Broker (may crash here → lost) ──► Consumer
                                                         commits offset
                                                         then processes
```

Use when: losing messages is acceptable and duplicates are intolerable (e.g. metrics counters where a retry would double-count).

### At-Least-Once

The producer retries until it receives an `ack` from the broker.  The consumer
commits its offset **after** successfully processing the message.

```
Producer ──sends──► Broker ──► Consumer
         ◄──ack──             processes
                              commits offset
         (retry on timeout)
```

A producer retry after a broker ack was lost in transit causes a **duplicate**
record in the log.  A consumer crash after processing but before committing
causes reprocessing on restart.

Use when: losing messages is unacceptable and duplicates can be deduplicated by
the consumer (idempotent processing).

### Exactly-Once

Achieved by combining two features:

**Producer idempotency** (`enable.idempotence=true`):
- The broker assigns each producer a `ProducerID` (via `InitProducerID`).
- Each batch carries a `ProducerEpoch` and monotone `BaseSequence`.
- The broker tracks `(ProducerID, ProducerEpoch) → LastSequence` in memory.
- Duplicate retries are detected and silently dropped; the original ack is
  returned.

**Transactions** (`transactional.id` + `read_committed` isolation):
- A producer opens a transaction (`beginTransaction`), writes to multiple
  topics, then either `commitTransaction` or `abortTransaction`.
- Consumers with `isolation.level=read_committed` only see records up to the
  **Last Stable Offset (LSO)** — the position of the first open transaction.
- An aborted transaction's records are physically present in the log but marked
  with a control batch (abort marker); committed consumers skip them.

```
Producer                   Broker                   Consumer
  ──InitProducerID──►       assigns PID=42
  ──BeginTxn──►
  ──Produce(PID=42,seq=0)─► writes (pending)
  ──Produce(PID=42,seq=1)─► writes (pending)        (LSO doesn't advance)
  ──CommitTxn──►            writes commit marker
                             LSO advances            ──Fetch (read_committed)──►
                                                      sees both records
```

**In this codebase:**
- `ProducerStateManager` (`broker/producer_state.go`) implements idempotency.
- Transactions are not yet implemented; `LSO == HWM` always.

---

## 2. Bulk Batch Reads

When a consumer calls `Fetch`, the broker does **not** return individual
records — it returns whole `RecordBatch` objects.  This has performance
consequences that are easy to miss.

### Why does the broker return whole batches, not the exact record?

Three reasons the broker cannot return a single record:

- **Storage alignment**: the index points to batch-start file positions, not
  individual record positions.  The broker has no way to seek directly to a
  record without reading the whole batch header first.
- **Zero-copy**: the broker can `sendfile()` raw log bytes to the network
  socket without deserialising any record — impossible if you had to extract
  one record from the middle of a compressed batch.
- **Compression**: the entire records section of a batch is compressed as a
  unit.  To extract one record you would have to decompress the whole batch,
  defeating the purpose.

The consumer SDK receives the batch, iterates its records, and skips any whose
`baseOffset + offsetDelta < fetchOffset`.

### What the broker does

1. Binary-search the sparse index to find the file position of the nearest
   batch whose `BaseOffset <= fetchOffset`.
2. Forward-scan from that position, reading full batches (header + body) until
   `maxBytes` is reached or the log end is hit.
3. Send the raw bytes to the consumer.

Batches that end before `fetchOffset` (i.e. `baseOffset + recordCount - 1 <
fetchOffset`) are skipped — see `Segment.Read` in `storage/segment.go`.

### Consumer-side consequence

A consumer asking for offset 5 may receive a batch with `BaseOffset=3` that
contains offsets 3, 4, 5, 6, 7.  The consumer SDK iterates the batch and
skips records whose `BaseOffset + OffsetDelta < 5`.

### This codebase

`Log.Read` → `Segment.Read` → binary-searches index → forward-scans batches →
filters batches entirely before `startOffset` → returns remaining batches.
The caller (`handleFetch`) then calls `batch.Encode()` and concatenates into a
raw byte slice sent to the consumer.

---

## 3. GenerationID and LeaderID

These are two independent fencing mechanisms; they are easy to confuse because
both increment and both guard against "zombie" actors.

### GenerationID (Consumer Group Generation)

Scope: **consumer group coordinator**.

Each time a consumer group rebalances (a member joins, leaves, or times out),
the coordinator increments `Generation`.  Every subsequent Heartbeat and
OffsetCommit must carry the current `GenerationID`; stale ones are rejected
with `ILLEGAL_GENERATION`.

```
Generation 1: members [A, B]
  B crashes → session timeout → rebalance triggered
Generation 2: members [A, C]
  B recovers and sends Heartbeat(gen=1) → ILLEGAL_GENERATION (zombie B ignored)
```

Purpose: prevent a slow/crashed consumer from committing stale offsets that
would cause another consumer (now owning those partitions) to re-process
already-processed records.

**In this codebase:** `Group.Generation` in `coordinator/group.go`.
`CompleteRebalance()` increments it.

### LeaderID (Group Leader)

Scope: **JoinGroup / SyncGroup protocol**.

When members join, the broker designates one member as the **group leader**
(first to join, or re-elected on rebalance).  The broker tells all members
who the leader is in the JoinGroup response.

The leader is responsible for computing the partition assignment and sending it
to the broker in `SyncGroup`.  The broker distributes that assignment to all
members in their `SyncGroup` responses.

The broker does **not** compute assignments itself; it delegates to the leader
member.  This allows pluggable assignment strategies (`range`, `round-robin`,
`sticky`) to live in client code.

```
JoinGroup responses:
  Leader A ← {leaderID=A, members=[A,B,C], gen=2}  (full member list)
  Member B ← {leaderID=A, members=[], gen=2}        (empty list)
  Member C ← {leaderID=A, members=[], gen=2}

SyncGroup:
  Leader A → {assignments: [A→[0,1], B→[2], C→[3]]}
  Member B → {assignments: []}
  Member C → {assignments: []}

SyncGroup responses:
  A ← {assignment: [0,1]}
  B ← {assignment: [2]}
  C ← {assignment: [3]}
```

**In this codebase:** `Group.LeaderID` in `coordinator/group.go`.  The current
implementation always sets the last member to join as leader (not first).

### How they interact

GenerationID fences **offsets**; LeaderID fences **assignments**.  They are
orthogonal: a new generation has a new LeaderID (because the assignment must
be recomputed), but the LeaderID concept only exists inside a single rebalance
cycle.

---

## 4. Consumer Group Significance

Why does Kafka need a consumer group protocol at all?  Why not just have each
consumer track its own offset?

### What a consumer group provides

**Partition ownership**: each partition is consumed by exactly one member in the
group at a time.  This is enforced by the assignment protocol, not by locking
the log.

**Coordinated offset commits**: offsets are committed to the broker
(`__consumer_offsets` topic / in-memory WAL in this implementation) under a
group ID.  On restart, any member can resume from the committed offset.

**Fault tolerance**: if a member crashes, the coordinator detects a session
timeout and triggers a rebalance.  The orphaned partitions are reassigned to
surviving members.

**Parallelism**: a topic with N partitions can be consumed in parallel by up to
N members in the same group.  Members beyond N are idle (no partition assigned).

### What it does NOT provide

Multiple **independent** consumer groups each receive all records from a topic.
The log is not modified; each group has its own committed offset.  This enables
fan-out patterns (analytics + audit + real-time all reading the same topic).

### State machine

```
Empty ──JoinGroup──► PreparingRebalance ──all joined──► CompletingRebalance
  ▲                                                              │
  │                                                         SyncGroup
  │                                                              │
  └──all leave──── Stable ◄─────────────────────────────────────┘
                     │
                  Heartbeat
                     │
                session timeout → PreparingRebalance
```

### This codebase

The coordinator (`coordinator/coordinator.go`) manages all groups.  Each `Group`
object (`coordinator/group.go`) runs the state machine.  The handler
(`broker/handler.go`) implements the four group APIs: JoinGroup, SyncGroup,
Heartbeat, LeaveGroup.

---

## 5. Compression Responsibility

Kafka compression is a source of confusion because multiple layers are involved
and the responsibilities are split between producer, broker, and consumer.

### Who compresses?

**Producer** — compresses the records section of each `RecordBatch` and sets
bits 0-2 of `Attributes`:

```
0 = none
1 = GZIP
2 = Snappy
3 = LZ4
4 = ZSTD
```

The compressed bytes replace the raw records bytes in the batch.  The batch
header fields (`BaseOffset`, `RecordCount`, timestamps, etc.) remain
uncompressed.

### What the broker does (normally)

The broker stores and forwards the batch **as-is** without decompressing.
This is the "pass-through" model and is why Kafka's broker CPU is mostly I/O
bound, not compute bound.

The broker only needs to decompress a batch if it must inspect individual
records — for example, during log compaction (to find the latest value per key)
or to validate sequence numbers for idempotent producers.

### Who decompresses?

**Consumer** — decompresses the records section after receiving the batch from
the broker.  The consumer knows the compression type from `Attributes` bits 0-2.

### Broker re-compression

If a topic has `compression.type=lz4` configured and a producer sends a GZIP
batch, the broker must:
1. Decompress the GZIP payload.
2. Re-compress with LZ4.
3. Update the `Attributes` field.
4. Recompute the CRC.

This is rare in practice (most deployments let producers choose compression).

### This codebase

Previously the broker silently ignored the compression type, causing
`DecodeRecordBatch` to treat compressed bytes as raw record data and fail with
a parse error.

**Now (fixed):** `DecodeRecordBatch` checks `Attributes & 0x07`:
- `0` (none): decode records directly.
- `1` (GZIP): decompress with `compress/gzip` then decode records.
- Other: return an error (Snappy/LZ4/ZSTD require third-party packages).

After decoding, `Attributes` compression bits are cleared so that `Encode()`
always produces an uncompressed batch.  This means the broker is a
"decompress-on-read, serve-uncompressed" pass-through — correct but not
zero-copy.  A future optimisation could store the raw compressed bytes and
forward them directly.

---

## 6. Varint and Zigzag Encoding

Kafka uses two compact integer encodings inside `RecordBatch` to save wire and
disk space.

### Varint

Each byte contributes 7 bits of data; the MSB is a continuation flag
(`1 = more bytes follow`, `0 = last byte`).

```
Encoding 300 (9 bits → needs 2 bytes):
  300 = 0000010 | 0101100
Byte 1: 44 | 0x80 = 0xAC  (continuation set)
Byte 2: 2              = 0x02  (last byte)
Wire: [AC 02]  (2 bytes instead of 4)
```

### Zigzag

Without zigzag, `-1` as uint32 = `4294967295` — five varint bytes.  Zigzag
maps signed integers to unsigned so small negatives remain small:

```
0 → 0,  -1 → 1,  1 → 2,  -2 → 3,  2 → 4, ...
Encode: uv = uint32((v << 1) ^ (v >> 31))
Decode: v  = int32((u >> 1) ^ -(u & 1))
```

### Where Kafka uses them

`offsetDelta` and `timestampDelta` inside each `Record` are varint+zigzag
encoded.  Because every record stores a *delta* from the batch's
`baseOffset` / `baseTimestamp`, the deltas are tiny (often 0 or 1) and encode
to a single byte.  Storing absolute values would cost 8+8 = 16 bytes per
record for position and time alone.

**In this codebase:** `internal/protocol/types.go` — `ReadVarInt`, `WriteVarInt`.

---

## 7. Pipelining and Correlation IDs

Every Kafka request/response pair carries a `correlationID` (a monotone
client-assigned int32).  The broker echoes it back so the client can match
responses to in-flight requests — essential when pipelining multiple requests
on one TCP connection without waiting for each response.

```
Client                          Broker
  ── Request corrID=42 (Fetch) ──▶
  ── Request corrID=43 (Fetch) ──▶   (doesn't wait for 42's response)
       ◀── Response corrID=43 ──      (broker finished B first)
       ◀── Response corrID=42 ──
```

### This broker

Requests are processed **one at a time per connection** (sequential loop in
`internal/network/connection.go`).  The correlationID is still echoed
correctly for protocol compliance.  `KafkaClient.Send(corrID, req)` in
`internal/replication/client.go` now validates the echoed correlationID and
returns an error on mismatch.

### HTTP/1.1 vs HTTP/2 vs Kafka — multiplexing comparison

```
HTTP/1.1:
  One request per TCP connection at a time (or new connection per request)
  Kernel: 4-tuple (src_ip, src_port, dst_ip, dst_port) identifies connection
  No multiplexing — one connection, one stream

HTTP/2:
  Multiple streams on ONE TCP connection
  Each frame has stream_id (4 bytes in HTTP/2 frame header)
  Client map: { stream_id → callback }
  Kernel still sees one TCP connection — HTTP/2 demux is in userspace

Kafka:
  One persistent connection per broker
  Multiple requests pipelined on that connection
  Each response has correlation_id (same concept as HTTP/2 stream_id)
  Client map: { correlation_id → callback }
  TCP guarantees response order matches request order (same connection)
```

All three solve the same problem: matching responses to requests on a shared
transport.  HTTP/1.1 avoids it by serializing.  HTTP/2 and Kafka solve it
with per-message IDs — Kafka's `correlationID` is conceptually identical to
HTTP/2's `stream_id`.

---

## 8. Partitioning and Message Keys

A topic is split into N partitions, each an independent ordered log in its own
directory (`<dataDir>/<topic>-<partitionID>/`).

### How producers choose partitions

The message key lives inside the `Record` (not the request header).  Partition
selection is computed **on the client**, not the broker:

```
With key:     partition = murmur2_hash(key) % numPartitions
              same key → same partition → all events for that key are ordered
Without key:  round-robin (no ordering guarantee across partitions)
```

The broker never re-routes a Produce request.  If the client targets the wrong
partition the broker returns `NotLeaderForPartition`.

### Ordering guarantee

Kafka guarantees ordering **within a partition only**.  Send all events for
a given entity (user, order, etc.) with the same key to keep them ordered.

**In this codebase:** `internal/topic/topic.go` — `GetPartitionForKey` uses
FNV-32a as a substitute for murmur2.

---

## 9. Concurrency Model

### This broker — goroutine per connection

```go
go func() {
    c := NewConnection(conn, handler)
    c.Handle()  // blocking loop: read → handle → write → repeat
}()
```

Go goroutines start at ~2 KB stack (vs ~1 MB for OS threads).  100,000
connections ≈ 200 MB goroutine overhead — the standard Go server pattern.

All shared state (`TopicManager`, `Coordinator`, `OffsetManager`) is protected
by `sync.RWMutex`.

### Real Kafka (Java) — reactor pattern

- **1 Acceptor thread** — accepts connections, distributes to Processors
- **3 Processor threads** — NIO selectors; each handles many sockets, enqueues parsed requests
- **8 IO handler threads** — pull from queue, do storage/coordinator work

Result: 100,000 connections handled with ~11 threads total.

### Connection pooling (client side)

Kafka clients maintain **one persistent TCP connection per broker**.  A new
TCP handshake per request would add 10–100 ms overhead.  The `ReplicaFetcher`
in this codebase was fixed to reuse a persistent connection across all Fetch
iterations (`internal/replication/replica_fetcher.go`).

---

## 10. Rebalance Delay and Cascading Rebalance

### Why a delay exists

Without a delay, every consumer joining one-at-a-time triggers a full rebalance:

```
t=0ms    A joins → rebalance → A gets all partitions
t=100ms  B joins → rebalance → A, B split partitions
t=200ms  C joins → rebalance → A, B, C split partitions
= 3 rebalances instead of 1
```

`group.initial.rebalance.delay.ms` adds a wait after the first JoinGroup:

```
t=0ms    A joins → timer starts (e.g. 3000ms)
t=500ms  B joins → still waiting
t=2000ms C joins → still waiting
t=3000ms TIMER FIRES → one rebalance with {A, B, C}
```

The delay is a fixed timer; it cannot know how many consumers will eventually
join.

### Cascading rebalance (eager mode)

In eager rebalancing every rebalance **stops all consumption**:

```
All consumers revoke all partitions
 → JoinGroup (everyone)
 → SyncGroup (leader sends assignment)
 → All consumers resume
```

A new consumer joining mid-SyncGroup triggers another full stop.  In large
groups with frequent membership changes this can cause an infinite rebalance
loop.

### Cooperative rebalancing (Kafka 2.4+)

Two rounds, no full stop.  Members keep non-reassigned partitions throughout:

```
Round 1: Tell members what to revoke only.
Round 2: Reassign the freed partitions.
```

**This broker implements eager rebalancing only.**

---

## 11. HighWatermark, LEO, and LSO

Three offsets control partition visibility:

```
Log: [0][1][2][3][4][5]   LEO=6 (next to be written)
                  ^
              HWM=4  (consumers see up to here)
```

### How HWM advances

```
Single-broker (ISR = [leader]):
  Append() → LEO++ → advanceHighWatermarkLocked() → HWM = LEO immediately

Multi-broker (ISR = [leader, f1, f2]):
  Leader appends: LEO=100, HWM=95
  f1 fetches, reports LEO=98 → HWM = min(100,98,100) = 98
  f1 fetches again, reports LEO=100 → HWM = min(100,100,100) = 100
```

`acks=-1` means the producer waits until HWM reaches its batch.  In
single-broker mode this is instantaneous since HWM == LEO after every write.

### LSO (Last Stable Offset)

LSO = offset of the first open (uncommitted) transaction.  Consumers with
`isolation.level=read_committed` can only read up to LSO, not HWM:

```
LSO=50 (open txn), HWM=52

read_committed:   sees nothing at 50+ until txn commits or aborts
read_uncommitted: reads up to HWM normally
```

When the transaction commits/aborts, the broker writes a **control record**
(`attributes bit 5 = 1`, `offsetDelta = -1`) and LSO advances past it.

**In this broker:** transactions not implemented; LSO hardcoded to equal HWM.

### Naming caveat: `HighWatermark()` vs `LEO()`

`Log.HighWatermark()` in `storage/log.go` returns `nextOffset` — the
**Log End Offset** (next slot to write), not the committed HWM.  It was renamed
to `Log.LEO()` in this codebase.  The `partition.HighWatermark()` method
returns the actual committed HWM stored in `p.highWatermark`.  These are two
different things; confusing them causes ISR tracking bugs.

---

## 12. Segment File Structure

Each partition's data lives in a directory of rolling segment triplets:

```
data/orders-0/
  00000000000000000000.log        ← segment starting at offset 0
  00000000000000000000.index
  00000000000000000000.timeindex
  00000000000000001500.log        ← segment starting at offset 1500
  ...
```

### .log — append-only record storage

RecordBatches written sequentially with no gaps:

```
[batchA: baseOffset=0,  batchLen=X bytes]
[batchB: baseOffset=2,  batchLen=Y bytes]
[batchC: baseOffset=3,  batchLen=Z bytes]
```

Reads use `ReadAt(bytePosition)` — random access by byte offset.

### .index — sparse offset → byte-position map

Written every `IndexInterval` (4096) bytes of log data:

```
[count: 8 bytes]              ← written after entries (crash-safe)
[relOffset: 4][position: 4]   ← relOffset = absOffset - segmentBaseOffset
[relOffset: 4][position: 4]
[zeros...]                    ← pre-allocated to 10 MB
```

### .timeindex — sparse timestamp → offset map

```
[count: 8 bytes]
[timestamp: 8][relOffset: 4]
...
```

Used for `--offset timestamp:<ms>` consumer lookups.

### Lookup flow (consumer reads offset 1512, segment baseOffset=1500)

```
1. index.Lookup(1512): relOffset = 12
   Binary search → largest entry where relOffset <= 12 → position=4096
2. logFile.ReadAt(4096)
   Forward-scan: check each batch's baseOffset+lastOffsetDelta
   until the batch containing 1512 is found
3. Return that batch + all subsequent batches up to maxBytes
```

**In this codebase:** `internal/storage/segment.go` — `Read`, `Append`;
`internal/storage/index.go` — `Lookup`, `Append`, `TruncateTo`.

### Segment rolling: pre-write check

The roll check happens **before** the write, not after:

```
if activeSegment.Size() >= maxSegmentBytes → roll, then write to new segment
```

Consequence: if a 98 MB segment receives a 5 MB batch, the batch goes to the
existing segment (103 MB).  The **next** write triggers the roll.  Batches are
never split across segments.

---

## 13. Storage Layer: Step-by-Step Insertion Walkthrough

Three writes to a fresh partition, then one read.

### Initial state

```
data/test-0/
  00000000000000000000.log       (empty)
  00000000000000000000.index     (8-byte count=0 header, then zeros)

Log.nextOffset = 0
```

### Write batch A — baseOffset=0, 2 records, 50 bytes

```
1. batchA.BaseOffset = 0        (assigned from nextOffset)
2. Encode() → 50 bytes, position = 0
3. logFile.Write(50 bytes)
4. position==0 (first write) → index entry written:
   Index.Append(relOffset=0, position=0)
5. Log.nextOffset = 0 + 2 = 2

.log:   [0..49] batchA
.index: count=1, entry: relOff=0 → pos=0
```

### Write batch B — baseOffset=2, 1 record, 30 bytes

```
bytesSinceLastIndex = 50 < 4096 → no index entry
logFile.Write(30 bytes) at byte 50
Log.nextOffset = 3
```

### Write batch C — baseOffset=3, 3 records, 60 bytes

```
bytesSinceLastIndex = 80 < 4096 → no index entry
logFile.Write(60 bytes) at byte 80
Log.nextOffset = 6

.log:   [0..49] batchA  [50..79] batchB  [80..139] batchC
.index: count=1, entry0: relOff=0 → pos=0  (all that was written)
```

### Read starting at offset 2

```
1. Index.Lookup(offset=2): relOffset = 2 - 0 = 2
   Only entry: relOff=0 <= 2 → file position = 0
   (Sparse index; no entry for offset 2 — scan from nearest.)

2. Forward-scan from byte 0:
   batchA: baseOffset=0, lastOffset=1  →  1 < 2  SKIP (advance 50 bytes)
   batchB: baseOffset=2, lastOffset=2  →  2 >= 2 INCLUDE
   batchC: baseOffset=3, lastOffset=5  →  3 >= 2 INCLUDE

3. Return [batchB, batchC]
```

Consumer SDK iterates records from both batches and skips any individual
record whose `baseOffset + offsetDelta < 2` (none in this case).

---

## 14. Big-Endian and the Wire Frame

### Byte order

Every multi-byte integer on the Kafka wire is **big-endian** (most-significant
byte first — the TCP/IP network byte order convention from the 1970s).  Modern
x86 CPUs are little-endian, so Go must convert explicitly:

```
Number 1000 = 0x000003E8

Big-endian (wire):    [00][00][03][E8]
Little-endian (CPU):  [E8][03][00][00]

binary.BigEndian.Uint32([00 00 03 E8]) → 1000  ✓
Without conversion: reads [E8 03 00 00] as 3,892,314,112  ✗
```

### TCP framing

TCP is a byte stream with no message boundaries.  Every Kafka message on the
wire is prefixed by a 4-byte big-endian length:

```
[size=N: Int32][payload: N bytes][size=M: Int32][payload: M bytes]...
```

From `internal/network/connection.go`:

```go
var frameLen int32
binary.Read(c.conn, binary.BigEndian, &frameLen)
payload := make([]byte, frameLen)
io.ReadFull(c.conn, payload)
```

`io.ReadFull` keeps reading until exactly `frameLen` bytes are received,
handling TCP's fragmentation transparently.  It does **not** handle timeouts;
the caller must set `conn.SetDeadline()` before calling.

### Request wire layout (after the 4-byte size prefix)

```
Byte   Size  Field
[0..3]   4   Total message size (the prefix itself, not counted here)
[0..1]   2   API key      (Int16)
[2..3]   2   API version  (Int16)
[4..7]   4   Correlation ID (Int32)
[8..9]   2   ClientID length (Int16)
[10..X]  N   ClientID string
[X+1..]  ?   Request body (API-specific)
```

### Response wire layout

```
[0..3]   4   Total response size (4-byte prefix)
[0..3]   4   Correlation ID echoed back (Int32)
[4..]    ?   Response body (API-specific)
```

The broker echoes the `correlationID` so the client can match responses to
in-flight requests.  See also section 7 (Pipelining).

### Primitive field sizes

| Reader/Writer | Bytes | Go type | Kafka use |
|--------------|-------|---------|-----------|
| Int8         | 1     | int8    | magic, acks |
| Int16        | 2     | int16   | API key, version, error code |
| Int32        | 4     | int32   | correlation ID, partition ID |
| Int64        | 8     | int64   | offsets, timestamps |
| String       | 2+N   | Int16 length + UTF-8 | topic/client/group names (max 32 KB) |
| Bytes        | 4+N   | Int32 length + raw | record batches, keys, values |
| Varint       | 1–5   | zigzag int32 | record field deltas |

**Why String uses Int16 (max 32 767) but Bytes uses Int32 (max ~2 GB)**:
topic names and client IDs never exceed 32 KB; record batches can be megabytes,
so the larger length prefix is required.

### WriteInt16 — bit-shifting worked example

The encoder converts a multi-byte integer to big-endian by shifting:

```
v = 1000 = 0x03E8

Binary (16 bits):
  Bit pos: 15 14 13 12 11 10 9  8  7  6  5  4  3  2  1  0
  Bits:     0  0  0  0  0  0  1  1  1  1  1  0  1  0  0  0

v >> 8  →  shift all bits right 8:
  Result:   0  0  0  0  0  0  0  0  0  0  0  0  0  0  1  1
  = 0x03  →  byte(v>>8) = 0x03  (high byte)

byte(v) →  truncate to low 8 bits:
  Takes:    bits 7..0 = 1  1  1  0  1  0  0  0
  = 0xE8  (low byte)

Wire:  [0x03, 0xE8]  ← big-endian (high byte first)
Receiver:  0x03 × 256 + 0xE8 = 768 + 232 = 1000 ✓
```

### WriteInt32 — shift amounts for 4 bytes

```
32-bit integer = 4 bytes = bits 31..0

Byte 0 (most significant):  bits 31-24  →  v >> 24
Byte 1:                     bits 23-16  →  v >> 16
Byte 2:                     bits 15-8   →  v >> 8
Byte 3 (least significant): bits 7-0    →  v >> 0

Go: e.buf = append(e.buf, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
```

The pattern generalizes: for an N-byte integer, byte `i` is
`byte(v >> (8 * (N-1-i)))`.

### Full connection flow diagram

```
Client                              Broker (connection.go)
  │                                     │
  │──── TCP connect ────────────────────▶│
  │                                     │ goroutine spawned: go c.Handle()
  │                                     │
  │──── [size=45][API=0 ver=8           │
  │      corrID=42 clientID="my-app"    │
  │      produce body...] ─────────────▶│
  │                                     │ 1. binary.Read → frameLen=45
  │                                     │ 2. io.ReadFull → payload (45 bytes)
  │                                     │ 3. NewDecoder(payload)
  │                                     │ 4. DecodeRequestHeader
  │                                     │    → APIKey=0 (Produce)
  │                                     │ 5. handler.HandleRequest(header, decoder)
  │                                     │    → produce handler reads body
  │                                     │    → writes to storage
  │                                     │    → builds response bytes
  │                                     │ 6. writeResponse(corrID=42, responseBody)
  │◀─── [size=30][corrID=42]            │
  │      [produce response...] ─────────│
  │                                     │
  │ client matches corrID=42 to         │
  │ pending callback, processes result  │
  │                                     │
  │──── next request ───────────────────▶│  (loop continues)
```

The loop runs forever until the client disconnects or a read deadline fires.

---

## 15. RecordBatch Format

A `RecordBatch` is the atomic storage and transmission unit — the broker never
reads or writes individual records, only whole batches.

### Batch header (fixed-width, big-endian)

```
Field                     Type   Bytes  Notes
─────────────────────     ─────  ─────  ────────────────────────────────
baseOffset                int64    8    absolute log offset of first record
batchLength               int32    4    byte count of everything below
partitionLeaderEpoch      int32    4    epoch of the partition leader
magic                     int8     1    must be 2 (format version)
crc                       int32    4    CRC32C of attributes..records
attributes                int16    2    bits 0-2: compression; bit 3: timestamp type
                                        bit 4: isTransactional; bit 5: isControl
lastOffsetDelta           int32    4    offsetDelta of the last record
baseTimestamp             int64    8    timestamp of first record (epoch ms)
maxTimestamp              int64    8    timestamp of last record
producerId                int64    8    -1 for non-transactional producers
producerEpoch             int16    2    -1 for non-transactional producers
baseSequence              int32    4    sequence number for idempotency
recordsCount              int32    4    number of records in the batch
```

Total header size: 61 bytes.  `batchLength` counts from `partitionLeaderEpoch`
onward (i.e. everything except the first 12 bytes of `baseOffset` +
`batchLength`).  So `totalBatchSize = 12 + batchLength`.

### Record (variable-width, varint-encoded)

```
Field              Type     Notes
─────────────────  ──────   ──────────────────────────────────────
attributes         int8     reserved (always 0 for normal records)
timestampDelta     varint   ms since baseTimestamp (zigzag)
offsetDelta        varint   position within batch (zigzag)
keyLength          varint   -1 = null key
key                bytes
valueLength        varint   -1 = null value
value              bytes    the actual message payload
headers            array    (count + repeated key/value pairs)
```

### Why deltas?

```
Without deltas:
  Record 0: offset=1_000_000_000, timestamp=1_700_000_000_000  ← 16 bytes
  Record 1: offset=1_000_000_001, timestamp=1_700_000_000_005  ← 16 bytes

With deltas:
  baseOffset=1_000_000_000, baseTimestamp=1_700_000_000_000
  Record 0: offsetDelta=0, timestampDelta=0  ← 2 bytes
  Record 1: offsetDelta=1, timestampDelta=5  ← 2 bytes
```

Saving 14 bytes per record.  For 1 million records: 14 MB saved on wire and
disk.

### Control records (`offsetDelta = -1`)

When a transaction commits or aborts, the broker writes a **control batch**
(`attributes bit 5 = 1`) containing exactly one record with `offsetDelta = -1`
(a sentinel value, not a real message).  The record's key indicates the type:

```
key = [01 00]  → COMMIT marker
key = [00 00]  → ABORT marker
```

`read_committed` consumers skip records up to LSO and use the control record
to know whether to include or discard the preceding transactional records.

**In this codebase:** `internal/storage/record.go` — `RecordBatch` struct,
`Encode`, `DecodeRecordBatch`.  CRC32C (Castagnoli) is computed with
`crc32.Checksum(data, castagnoli)`.

---

## 16. API Keys and Version Negotiation

### Implemented APIs

```
Key  Name                Status
───  ──────────────────  ──────────────────
 0   Produce             implemented
 1   Fetch               implemented
 2   ListOffsets         implemented
 3   Metadata            implemented
 8   OffsetCommit        implemented
 9   OffsetFetch         implemented
10   FindCoordinator     implemented
11   JoinGroup           implemented
12   Heartbeat           implemented
13   LeaveGroup          implemented
14   SyncGroup           implemented
18   ApiVersions         implemented
19   CreateTopics        implemented
 4   LeaderAndIsr        not implemented (broadcast only; handler stubs)
```

### Version negotiation handshake

Every Kafka client sends `ApiVersions` (key 18) as its first request:

```
Client → ApiVersions Request
Broker → SupportedVersions map:
           Produce v0-v8, Fetch v0-v11, CreateTopics v0-v5, ...

Client negotiates: min(client_max, broker_max)
  Client supports Produce v0-v9
  Broker supports Produce v0-v8
  → Use Produce v8 for all subsequent requests
```

**Why it matters**: each API version may add/remove fields.  Without this
handshake the client might send v12 with extra fields the broker can't parse,
causing misaligned reads.

### Error codes

Every response carries an `Int16` error code.  `0 = success`.

```
Code  Name                       Meaning
   3  UnknownTopicOrPartition    topic/partition does not exist
   6  NotLeaderForPartition      client sent request to wrong broker
   7  RequestTimedOut            operation exceeded timeout_ms
  27  RebalanceInProgress        group is mid-rebalance; retry
  36  TopicAlreadyExists         CreateTopics on existing topic
```

The error code contract is identical across all Kafka client languages — it is
the binary API surface.

---

## 17. Offset Commit Mechanics and Data Loss Scenarios

Consumer groups track their read position by committing offsets to the broker.
The broker stores **whatever offset the client sends** — it performs no
validation against the actual log.

### Commit convention: last+1

```
Consumer receives records [offset 500, 501, 502]
Consumer processes all three.
Consumer calls commitSync():
  → OffsetCommitRequest { group, topic, partition, offset=503 }
    ↑ commits 503, not 502 — the NEXT offset to fetch, not the last consumed

On restart or rebalance:
  OffsetFetch → 503
  Consumer resumes from 503 (correct)
```

### auto.offset.reset (first-time consumers)

```
OffsetFetch returns -1 (no committed offset for this group)

auto.offset.reset=earliest → ListOffsets(-2) → fetch from log start
auto.offset.reset=latest   → ListOffsets(-1) → fetch from HWM (skip history)
```

### Data loss via auto-commit

```
Enable auto.enable.commit=true (default), auto.commit.interval.ms=5000

t=0s    consumer.poll() → receives [offset 500, 501, 502]
t=5s    auto-commit fires → commits 503  (BEFORE processing completes)
t=5.1s  consumer crashes mid-processing (processed 500, not 501, 502)

On restart:
  OffsetFetch → 503
  Consumer starts at 503 — 501 and 502 are silently skipped forever
  (Records still exist in Kafka; only the consumer's pointer moved)
```

Fix: use manual `commitSync()` after processing, not auto-commit.

### Duplicate processing

```
Consumer processes [500, 501, 502]
Consumer crashes BEFORE committing 503

On restart:
  OffsetFetch → 500 (last committed)
  Consumer re-processes 500, 501, 502
```

This is the at-least-once pattern.  Make processing idempotent to tolerate it.

**In this codebase:** `internal/broker/offset_manager.go` — `CommitOffset`,
`replayWAL`.  The WAL is an append-only JSON file; last write wins on replay.
No fsync — last few commits are lost on power failure.

---

## 18. Consumer Group Protocol — Deep Dive

### Roles: coordinator vs. group leader

```
Kafka Coordinator (broker role):
  One broker per consumer group.
  Manages: membership, rebalances, heartbeats, offset storage.
  Found via FindCoordinator(groupID).

Group Leader (client role):
  One consumer within the group (typically first to join).
  Runs the partition assignment algorithm locally.
  Sends SyncGroup with assignments for ALL members.
  This is NOT the broker partition leader — it is a client-side role.
```

### FindCoordinator routing

Real Kafka hashes the `groupID` to determine which partition of
`__consumer_offsets` owns the group, then returns the leader of that partition:

```
partition = abs(murmur2(groupID)) % 50   (50 = default partition count)
→ broker that leads __consumer_offsets-23 is the coordinator for this group
```

**This broker:** always returns itself regardless of `groupID`.

### Full JoinGroup → SyncGroup → Heartbeat flow

```
Phase 1 — JoinGroup (membership formation)
  All members → JoinGroup → coordinator
  Coordinator:
    Assigns memberIDs to new members
    Sets state = CompletingRebalance
    Elects leader (first to join in real Kafka; last to join here — known bug)
  Response to leader: full member list, generationID
  Response to followers: empty member list, same generationID

Phase 2 — SyncGroup (assignment distribution)
  Leader runs assignment algorithm (range/roundrobin/sticky)
  Leader → SyncGroup with Assignments[] for ALL members
  Followers → SyncGroup with empty Assignments[]
  Coordinator:
    CompleteRebalance(): Generation++, State=Stable
    Returns each member's slice of the assignment

Phase 3 — Steady state
  Every 3s: member → Heartbeat → coordinator
  Coordinator returns: None or REBALANCE_IN_PROGRESS
  On REBALANCE_IN_PROGRESS: stop, commit offsets, go to Phase 1

Phase 4 — Leave
  Graceful: consumer.close() → LeaveGroup → immediate removal
  Crash:    session timeout (default 45s) → background checker removes member
  Both trigger State = PreparingRebalance → other members notified on heartbeat
```

### GenerationID: zombie fencing

```
Generation=1, Consumer-A owns partition-0
New consumer joins → rebalance → Generation=2, Consumer-B owns partition-0
Consumer-A was slow, missed the rebalance:
  A sends Heartbeat(generationID=1)
  Coordinator: 1 != 2 → ILLEGAL_GENERATION
  A must JoinGroup again to receive generation-2 assignment

Why this matters:
  A might try to commit offsets for partition-0 with gen=1.
  Kafka 2.0+ rejects OffsetCommit with wrong generation.
  Prevents zombie A from overwriting B's committed position.
```

### Partition assignment algorithms (run on the group leader client)

```
Range (default):
  Per topic: divide partitions into contiguous ranges, one range per consumer.
  3 partitions, 2 consumers → consumer0=[0,1], consumer1=[2]
  Problem: uneven load when multiple topics have different partition counts.

RoundRobin:
  All partitions across all topics sorted globally, distributed round-robin.
  More even. Loses topic affinity.

Sticky (Kafka 2.4+):
  Like RoundRobin but minimizes movement on rebalance.
  Keeps existing assignments where possible.

Cooperative/Incremental (Kafka 2.4+):
  Two rounds: first identifies what to revoke, second assigns freed partitions.
  Members keep non-moving partitions throughout — no stop-the-world pause.
```

### `session.timeout.ms` vs `max.poll.interval.ms`

```
session.timeout.ms (default 45s) — server-side:
  Coordinator declares consumer dead if no heartbeat within this window.
  Heartbeat thread fires independently of poll(), keeping this alive.

max.poll.interval.ms (default 5min) — client-side:
  If poll() not called within this window, the client voluntarily sends LeaveGroup.
  Guards against: consumer alive (heartbeating) but stuck processing a huge batch.
  Tune to: worst-case processing time for one batch of records.
```

**In this codebase:** `internal/coordinator/group.go` (state machine),
`internal/coordinator/coordinator.go` (registry + session timeout checker),
`internal/broker/handler.go` (JoinGroup, SyncGroup, Heartbeat, LeaveGroup
handlers).

---

## 19. Producer Idempotency: ProducerID, Epochs, and acks

### ProducerID and ProducerEpoch

```
ProducerID:    unique ID per producer process, assigned by broker via InitProducerId.
               Persists across restarts (broker stores it in .snapshot files).

ProducerEpoch: lifetime counter for a ProducerID.
               0 = first lifetime.  Increments on restart / re-init.
               Fences zombie instances from old lifetimes.

BaseSequence:  monotone counter within one (ProducerID, Epoch) lifetime.
               Reset to 0 on new epoch.
               Gap detection: broker rejects if BaseSequence > expected.
               Duplicate detection: broker drops if BaseSequence < expected.
```

### ProducerStateManager rules (this broker)

```
ProducerID == -1       non-idempotent → always accept
No entry, seq != 0     OutOfOrderSequenceNumber (first batch must start at 0)
seq == expectedNext    accept, update lastSeq + lastCount
seq < expectedNext     DuplicateSequenceNumber (silent drop)
seq > expectedNext     OutOfOrderSequenceNumber (gap detected — return error)
```

**File:** `internal/broker/producer_state.go`.  State is in-memory only; lost
on broker restart (no snapshot files implemented).

**Real Kafka persistence**: ProducerState is checkpointed to `.snapshot` files
when a segment rolls.  On restart the broker loads the most recent snapshot
then replays the log forward from that offset, so idempotency is preserved
across restarts.

### acks semantics

```
acks=0  fire and forget
  No response waited for.  Data lost silently if broker fails.
  Use: high-throughput non-critical events (metrics, clickstream).

acks=1  leader acknowledges
  Response after leader writes to local log.
  Risk: leader crashes before followers replicate → data lost even with success ack.

acks=-1  all ISR members acknowledge
  Response after ALL in-sync replicas have written the batch.
  Requires: min.insync.replicas satisfied (e.g., 2 out of 3 replicas).
  Cost: latency = slowest ISR member's disk write.

Single-broker mode (ISR = [leader only]):
  acks=-1 returns immediately after leader write.
  HWM == LEO after every Append, so the acks=-1 polling loop in handleProduce
  exits on its first iteration.
```

---

## 20. Controller — Cluster Membership and Leader Election

### What the controller does

Exactly one broker in a Kafka cluster is the **active controller**.  It:
1. Tracks broker liveness via heartbeats
2. Elects a new partition leader when a leader broker dies
3. Broadcasts the new assignment via `LeaderAndIsr` (API key 4)

**In this codebase:** the controller lives in-process
(`internal/controller/controller.go`).  In real Kafka (KRaft), it lives in a
replicated Raft log.

### Data structures

```
BrokerInfo
  ID              int32
  Host / Port     string / int
  LastHeartbeat   time.Time   ← updated on Heartbeat() call
  Alive           bool        ← false when heartbeat expires

PartitionAssignment
  Topic / PartitionID   string / int32
  LeaderID              int32
  ISR                   []int32
  LeaderEpoch           int32   ← incremented on every leader change

Controller
  brokers         map[int32]*BrokerInfo
  assignments     map[{Topic,PartitionID}]*PartitionAssignment
  heartbeatTimeoutMs  int64
  controllerEpoch int32       ← incremented on every broker failure
```

### Heartbeat and failure detection flow

```
Broker starts → controller.RegisterBroker(id, host, port)
  brokers[id] = {Alive:true, LastHeartbeat:now}

Every heartbeatTimeoutMs/2:
  controller.CheckBrokerHealth()
    for each broker where Alive=true:
      if now - LastHeartbeat > heartbeatTimeoutMs:
        Alive = false
        handleBrokerFailureLocked(id):
          controllerEpoch++
          for each partition where LeaderID == deadBrokerID:
            newLeader = electFromISR(isr, exclude=deadBrokerID)
            if newLeader == -1 → partition OFFLINE
            remove deadBrokerID from ISR
            assign.LeaderID = newLeader
            assign.LeaderEpoch++
            → fires LeaderChangeHandler callback in goroutine
```

### Leader election: `electFromISR`

Scan ISR left-to-right; return first live non-dead member:

```
isr = [broker1, broker2, broker3],  dead = broker1
  broker1 == exclude → skip
  broker2: Alive=true → elect broker2
```

Simple preferred-replica election — no "clean election" epoch validation as in
real Kafka.

### Gaps vs real Kafka

```
Gap                          Detail
────────────────────────     ────────────────────────────────────────────
Heartbeat not wired          Heartbeat() exists but handler.go never
                             calls it; controller cannot detect failure
AssignPartition not called   controller.AssignPartition() never called
                             from CreateTopics handler
Epochs not in responses      controllerEpoch/LeaderEpoch tracked but
                             Metadata/Produce responses hardcode 0
No unclean leader election   ISR empty → partition OFFLINE;
                             unclean.leader.election.enable not honoured
```

---

## 21. Replication — Follower Fetch Loop

### Pull-based design

Kafka replication is **pull-based**: followers fetch from the leader exactly
like a consumer, but with `replicaID` set to their broker ID (not `-1`).  The
leader uses this to distinguish replica fetches, update LEO tracking, and
advance the HighWatermark.

### Full fetch loop

```
ReplicaFetcher.Start(ctx)
  └── loop:
        ctx.Done()? → return
        fetchOnce():
          client.Dial(leaderAddr)          ← persistent conn (fixed)
          buildFetchRequest(correlationID)
            apiKey=1, replicaID=our brokerID
            per topic/partition: fetchOffset=our LEO, maxBytes=1MB
          client.Send(corrID, req)
            write: [4-byte length][request bytes]
            read:  [4-byte length][response body]
            validate echoed correlationID
          processFetchResponse(respBytes)
            per topic → per partition:
              if errorCode != 0 or recordSetLen == 0 → skip
              multi-batch loop:
                batchLen = BigEndian.Uint32(remaining[8:12])
                totalSize = 12 + batchLen
                storage.DecodeRecordBatch(batchBytes)
                state.Partition.Append(batch)
                batchPos += totalSize
              state.FetchOffset = state.Partition.LogEndOffset()
              state.Partition.UpdateReplicaLEO(replicaID, newLEO)
        if err: sleep 1s, retry
```

### How replicaID signals "I am a replica"

```
Consumer fetch:   replicaID = -1
  → broker does NOT call UpdateReplicaLEO
  → returns data up to HWM only

Replica fetch:    replicaID = 5 (follower broker ID)
  → broker calls partition.UpdateReplicaLEO(5, fetchOffset)
  → may advance HighWatermark
  → returns data past HWM (followers can see uncommitted records)
```

### HWM advancement via fetch

```
Multi-broker scenario (ISR = [leader, f1, f2]):
  Leader appends at LEO=100.  HWM=95 (f1/f2 last at 95).
  f1 sends Fetch(fetchOffset=95) → leader calls UpdateReplicaLEO(f1, 95) → HWM stays 95
  f1 receives batch → f1 LEO=100 → next Fetch(fetchOffset=100)
  f2 also catches up to 100
  UpdateReplicaLEO sets both to 100
  advanceHighWatermarkLocked: min(100, 100, 100) = 100 → HWM=100
  Consumer can now read up to offset 100.
```

### Self-correcting catch-up

`state.FetchOffset = state.Partition.LogEndOffset()` is set from the actual
local LEO after each `Append`, regardless of how far behind the follower was.
The next Fetch request automatically asks the leader for data from the new LEO —
no special handling needed for a follower that is far behind.

### Gaps vs real Kafka

```
Gap                         Detail
──────────────────────────  ───────────────────────────────────────────
No truncation on reconnect  Real followers call OffsetForLeaderEpoch,
                            compare with leader's epoch boundary, and
                            truncate local log if diverged.  Not here.
OFFSET_OUT_OF_RANGE         Should reset FetchOffset to earliest/latest.
                            Here: all errors just skip the partition.
UpdateReplicaLEO on wrong   Same-process: rf.replicaID updates follower's
object                      own Partition struct, not the leader's.
                            In multi-process Kafka this is correct because
                            the update travels via the Fetch request itself.
```

**Files:** `internal/replication/replica_fetcher.go`,
`internal/replication/client.go`.

---

## 22. TruncateToOffset and Replica Truncation

When a follower reconnects after a leader failover, it may have records the
new leader does not.  The follower must truncate its log back to the last
**common** offset before resuming replication.

### `Log.Truncate(offset)` walkthrough

Using the three-batch example from section 13 (batchA=0, batchB=2, batchC=3):

```
Log.Truncate(offset=3):

1. findSegment(3) → segment[0] (only one segment)
2. No segments after index 0 → nothing to delete.
3. segment[0].TruncateToOffset(3):

   a. Index.Lookup(3):
      relOffset = 3 - 0 = 3
      entry0: relOff=0 <= 3 → file position = 0

   b. Forward scan from position 0:
      pos=0:  baseOffset=0 < 3  → skip (advance 50 bytes)
      pos=50: baseOffset=2 < 3  → skip (advance 30 bytes)
      pos=80: baseOffset=3 >= 3 → truncateAt = 80, break

   c. logFile.Truncate(80)  → .log is 80 bytes (batchA + batchB only)
   d. s.size = 80

   e. Index.TruncateTo(offset=3):
      relOffset = 3 - 0 = 3
      Binary search for first entry with relOff >= 3:
        entry0: relOff=0 < 3 → left=1
      newEntries = 1  (entry0 kept — it points to pos=0, which is still valid)
      Truncate index file to 8 (header) + 1×8 (entry) = 16 bytes.

4. l.nextOffset = 3
```

**Disk state after truncation:**

```
.log    [0..49]  batchA (offset 0)
        [50..79] batchB (offset 2)
        batchC is gone
.index  [0..7]   header: count=1
        [8..15]  entry0: relOff=0, pos=0
```

### Why the index keeps entry0

After truncation to offset 3, byte position 0 still contains `batchA`
(offsets 0-1).  `entry0` correctly points to that data.  Keeping it avoids
regressing to a full segment scan for lookups on offsets < 3.

### Interaction with multi-segment logs

If there are segments after the truncation point, `Log.Truncate` deletes them
entirely (`os.Remove` of their `.log`, `.index`, `.timeindex` files) before
truncating the target segment.

**Files:** `internal/storage/log.go` — `Truncate`;
`internal/storage/segment.go` — `TruncateToOffset`;
`internal/storage/index.go` — `TruncateTo`.

---

## 23. Index Restart Bug and Fix

### The bug (before the fix)

On startup, `NewIndex` pre-allocates the index file to 10 MB:

```go
file.Truncate(maxIndexBytes)  // extends file to 10 MB
stat, _ := file.Stat()
entries = stat.Size() / IndexEntrySize  // 10MB / 8 = 1,310,720
```

All 1,310,720 entries contain `[00 00 00 00][00 00 00 00]` (zeros = relOff=0,
pos=0).  `Lookup` binary-searches this array and always returns `pos=0`,
forcing every read to scan from the start of the segment.  Performance degrades
from O(log n) to O(segment_size).

Worse: if any garbage byte in those zeroed entries produces a `relOff` greater
than the target, the binary search returns `pos=0` even when a real entry
pointing to a later position exists.

### The fix (8-byte count header)

The count of real entries is stored in the first 8 bytes of the index file:

```
[count: uint64 8 bytes][entry0: 8 bytes][entry1: 8 bytes]...[zeros]
```

On `NewIndex`:

```go
file.Truncate(maxIndexBytes)   // re-extend to 10 MB
readAt(0, 8 bytes) → count     // read actual entry count
entries = count                 // e.g. 1, not 1,310,720
```

Write order is **entry first, then count** (crash-safe):

```go
writeAt(entry, IndexHeaderSize + entries*IndexEntrySize)  // write data
entries++
writeAt(count, 0)                                          // commit count
```

If the broker crashes after writing the entry but before updating the count,
the entry is silently ignored on restart (count points to the slot before it).
The entry is effectively lost, but the index remains consistent.

### Lookup with correct count

```
entries = 1 (after fix, after writing batchA)

Lookup(offset=2):
  relOffset = 2 - 0 = 2
  Binary search over 1 entry (not 1,310,720):
    entry0: relOff=0 <= 2 → file position = 0
  Forward scan from 0 → finds batchB at pos=50
```

O(1) index search instead of O(1.3M) false-positive-filled search.

**File:** `internal/storage/index.go` — `NewIndex`, `Append`, `Lookup`,
`TruncateTo`.
