# Phase 2: Storage Engine — The Append-Only Log

## Overview

This document explains Kafka's storage engine in complete detail — why it chose an append-only log over traditional databases, how the OS page cache becomes Kafka's primary cache, the full RecordBatch binary format, and how sparse indexing achieves O(log n) lookups with minimal memory.

---

## Why an Append-Only Log? The Physics of Disks

### Sequential vs Random I/O Performance

The choice of an append-only log is rooted in **fundamental hardware characteristics**:

**Hard Disk Drives (HDDs):**
```
Sequential write:  ~100-200 MB/s
Random write:      ~1-2 MB/s  (100x slower!)
Seek time:         ~10ms per seek

Why? Mechanical head must physically move to the target cylinder.
```

**Solid State Drives (SSDs):**
```
Sequential write:  ~500-3000 MB/s
Random write:      ~50-300 MB/s  (10x slower)
Write amplification: Every 4KB write may trigger a full block erase

Why? Flash memory must erase entire blocks before rewriting.
```

**Write amplification in detail:**

Flash memory has a strict two-tier structure:
```
Flash Chip
├── Block (128KB–2MB) ← erase unit (can only erase whole blocks)
│   ├── Page (4KB–16KB) ← read/write unit
│   ├── Page
│   └── ... 64–512 pages per block
```

Flash can only write to a **blank (erased) page**. To update an existing page:
1. Read entire block (256KB) into SSD controller RAM
2. Modify the 4KB page in RAM
3. **Erase the entire block** on flash (all 256KB invalidated)
4. Write the modified block back (256KB physically written)

You wrote 4KB of user data but the SSD moved 256KB. Write amplification = 256KB / 4KB = **64×**. This burns through flash cell erase cycles 64× faster. Sequential writes are exempt — they write to fresh erased pages directly, amplification ≈ 1×.

**Seek time in detail (HDD):**
```
HDD anatomy:
  ├── Spinning magnetic platters (7200 RPM)
  ├── Actuator arm (physical motor)
  └── Read/write head (at tip of arm)

Access time components:
  1. Seek time (~5-10ms): arm physically moves to the correct track
  2. Rotational latency (~4ms): wait for correct sector to spin under head
                                (7200 RPM = 8.3ms/rotation, avg wait = 4ms)
  3. Transfer time (~0.1ms): actual data read

Total: ~10ms per random access
```

At 10ms per random seek: 1000 random I/O ops/sec maximum. SSDs have zero mechanical seek — electronic addressing takes nanoseconds.

### The Database Problem: Random I/O Everywhere

**Traditional database write path:**
1. Write to WAL (Write-Ahead Log) — sequential ✓
2. Update B-tree index node — **random seek**
3. Update table page — **random seek**
4. Update secondary index — **random seek**
5. Checkpoint WAL — sequential ✓

A single logical INSERT triggers **3-5 random I/O operations**. At 10ms seek time, that's **50-100ms per write** = 10-20 writes/second.

**Why even sequential PKs don't eliminate random seeks:**

Auto-increment primary keys make leaf page writes sequential (rows append to the rightmost page). But:
- When a leaf page fills → it **splits** into two pages. The parent internal node must record the split, and internal nodes are scattered across disk → random seek
- **Secondary indexes are always random:** An index on `(email)` stores entries sorted by email. Inserting in PK order means inserting in random email-alphabetical order → random seeks
- Even with sequential PKs, WAL + B-tree + secondary index maintenance adds 3+ random seeks per insert

**Kafka's write path:**
1. Append RecordBatch to tail of log — sequential ✓
2. (Optional) Update sparse index every 4KB — sequential ✓

A single write = **1 sequential append**. At 100 MB/s throughput and 1KB average message size, that's **~100,000 writes/second**.

### The Log IS the Storage

Key insight: Kafka doesn't have a "storage layer" with a "log on top." The append-only log **IS** the storage format, both on disk and in memory (via page cache). Contrast:

**Postgres:**
```
Application → WAL → heap pages → B-tree index
(The log is a temporary recovery structure)
```

**Kafka:**
```
Application → log segment → [done]
(The log is the permanent storage structure)
```

Consumers read directly from the log. There's no "table" to reconstruct from the log — the log is the table.

---

## The Filesystem AS the Database

### Why Kafka Skips the Buffer Pool

**MySQL/InnoDB architecture:**
- Maintains an in-memory buffer pool (default 128 MB to 10 GB)
- Custom eviction policy (LRU with scan-resistant heuristics)
- Explicit cache warming on startup

**Kafka's architecture:**
- Writes to disk via normal `write()` syscall
- Data lands in the **OS page cache** (kernel memory)
- OS decides when to flush dirty pages to disk (typically ~30s)
- OS decides what to evict (uses global LRU across all processes)

### The Double-Caching Problem

InnoDB reads a page from disk in two steps:
```
Disk → OS page cache (kernel RAM)  ← kernel copies here
     → InnoDB buffer pool (app RAM) ← InnoDB copies here again
```

The same 16KB page exists in RAM twice. On a 32GB server with 16GB buffer pool, you effectively have only 16GB of useful cache — the other 16GB is wasted holding duplicates of what the page cache already has.

### Why Kafka's Approach Is Better

1. **No double caching:** Kafka uses the page cache directly. Data exists once in RAM.

2. **Better global optimization:** The OS can balance page cache memory across all processes. InnoDB's buffer pool is blind to other processes and fixed-size.

3. **Zero-copy possible:** With kernel-managed buffers, you can use `sendfile()` (see below). InnoDB's custom buffer pool can't be DMA'd directly by the NIC.

4. **Simpler code:** No cache invalidation bugs, no warmup logic, no `innodb_buffer_pool_size` tuning.

### The Write Path Diagram

```
Producer
    │
    ├─► [write() syscall — copies data from app buffer → kernel page cache]
    │    Returns immediately. No disk I/O yet.
    │
    ▼
Kernel Page Cache (dirty page)
    │
    ├─► [Background flusher thread]
    │    Wakes every vm.dirty_writeback_centisecs (default 5s)
    │    Flushes pages older than vm.dirty_expire_centisecs (default 30s)
    │    Also triggers if dirty pages > vm.dirty_background_ratio (10% of RAM)
    │    Blocks all writes if dirty pages > vm.dirty_ratio (20% of RAM)
    │
    ▼
Physical Disk
```

**Key point:** The `write()` syscall returns **immediately** after copying data to the page cache. The producer doesn't wait for disk.

**Durability via replication, not fsync:** Even `acks=all` only guarantees data is in the page cache of all ISR replicas — not on disk. The probability of all ISR members crashing within the ~30s flush window is extremely low. For guaranteed disk persistence, `flush.messages=1` forces `fsync()` after every write, but this destroys throughput (~10ms per write on HDD). Production uses replication-factor=3 + min.insync.replicas=2 instead.

### The Read Path: No Disk Touches If You're Fast

```
Consumer (reading offset 1000)
    │
    ├─► [read() syscall at offset X]
    │
    ▼
Kernel checks page cache
    │
    ├───► [HIT] → data in memory, return immediately (µs latency)
    │
    └───► [MISS] → read from disk (ms latency)
                   → populate page cache
                   → next consumer read = HIT
```

**The zero-disk scenario:** If producers and consumers are at similar offsets (e.g., consumer is 5 seconds behind), the data is still hot in the page cache when the consumer reads it. **The disk is never touched.** This is how Kafka sustains multi-GB/s throughput on a single broker.

---

## Zero-Copy with `sendfile()`

### The Normal Read-to-Socket Path (4 Copies!)

```
1. Disk → Kernel buffer (DMA)
   (NIC hardware writes directly to kernel RAM — CPU not involved)
2. Kernel buffer → Application buffer (copy_to_user)
   (CPU copies bytes from kernel memory → your process memory)
   Why? User space cannot directly access kernel memory — MMU protection.
   copy_to_user() validates the user address before copying.
3. Application buffer → Socket buffer (copy_from_user)
   (CPU copies bytes from your process memory → kernel socket buffer)
4. Socket buffer → NIC (DMA)
   (NIC hardware reads from kernel RAM → wire — CPU not involved)

Total: 2 DMA + 2 CPU copies = 4 data movements
Context switches: 4 (user→kernel→user→kernel)
```

For a 1 MB message, that's **4 MB of data moved** (1 MB × 4).

**Why copy_to_user / copy_from_user exist:** User space and kernel space are separate virtual memory domains enforced by the CPU's MMU. A user-space pointer could be invalid, or point to kernel memory (security attack). These kernel functions validate the address range before copying, preventing privilege escalation.

### The `sendfile()` Path (2 Copies!)

```
1. Disk → Kernel page cache (DMA)
2. Kernel page cache → NIC (descriptor copy + DMA, ~zero CPU cost)
   - Kernel passes physical page addresses to NIC DMA engine as a "scatter-gather" descriptor
   - NIC reads directly from those physical RAM pages → wire
   - CPU never copies the data bytes

Total: 2 DMA + 0 CPU copies = 2 data movements
Context switches: 2 (user→kernel→user)
```

For a 1 MB message, that's **2 MB of data moved**. **50% reduction.**

**Why this requires OS page cache:** The `sendfile()` path works because the page cache uses regular physical RAM pages that the NIC's DMA engine can access directly. InnoDB's custom buffer pool lives in application heap — it cannot be DMA'd to the NIC without an extra copy step. This is why Kafka's choice to use the OS page cache is a prerequisite for zero-copy to work.

### The Syscall

```c
#include <sys/sendfile.h>

ssize_t sendfile(
    int out_fd,     // output: socket file descriptor (e.g., fd=3 for client connection)
    int in_fd,      // input: log file descriptor (e.g., fd=5 for 00000000.log)
    off_t *offset,  // byte offset in the log file to start reading from
    size_t count    // how many bytes to send
);
```

A **file descriptor** is an integer the OS assigns when you `open()` a file. The kernel uses it to look up the actual file in its internal tables. `in_fd=5` might mean `/var/kafka/data/topic-0/00000000.log`.

Kafka's Java implementation uses `FileChannel.transferTo()`, which maps to `sendfile()` on Linux:

```java
fileChannel.transferTo(position, count, socketChannel);
```

**Impact:** At 10 Gbps network speed, zero-copy eliminates 2 CPU copies × 1.25 GB/s, plus associated cache pollution, TLB pressure, and context switch overhead — totaling ~2-3 CPU cores saved in practice.

---

## Partition Directory Layout on Disk

Each partition is a directory containing multiple segments:

```
/var/lib/kafka/data/
└── my-topic-0/                          ← Partition 0 of "my-topic"
    ├── 00000000000000000000.log         ← Segment 0 (base offset 0)
    ├── 00000000000000000000.index       ← Offset index for segment 0
    ├── 00000000000000000000.timeindex   ← Timestamp index for segment 0
    ├── 00000000000000004096.log         ← Segment 1 (base offset 4096)
    ├── 00000000000000004096.index
    ├── 00000000000000004096.timeindex
    ├── 00000000000000008192.log         ← Segment 2 (base offset 8192)
    ├── 00000000000000008192.index
    ├── 00000000000000008192.timeindex
    └── leader-epoch-checkpoint          ← Leader epoch cache (Phase 7)
```

**Filename format:** 20-digit zero-padded base offset (e.g., `00000000000000004096`).

**Filename IS the mapping.** The 20-digit number is the base offset (first offset stored in that segment). No separate catalog needed — to find which segment contains offset X, binary search the sorted list of filenames.

**What each file contains:**
- `.log`: RecordBatches in order, from base_offset to (next_segment_base - 1)
- `.index`: Sparse map of `relativeOffset → bytePosition` in the .log file
- `.timeindex`: Sparse map of `timestamp → relativeOffset`

**Why segments?** A single file can't grow forever:
1. Deletion would require rewriting the entire file to remove old data
2. fsync on a 100 GB file is very slow
3. Log compaction can only operate on closed (non-active) segments

Segments enable **O(1) deletion** — just `rm` the three files (.log, .index, .timeindex). No master catalog to update. Kafka's segment list is rebuilt by scanning the directory on startup.

---

## The Offset Index: Sparse and Fast

### Why Not a Full Index?

Imagine a log with 1 billion records:
- Record size: ~1 KB
- Full index entry: 8 bytes (4 bytes offset + 4 bytes position)
- Full index size: 1B × 8 bytes = **8 GB**

That's **8 GB of index** for **1 TB of log data** — nearly 1% overhead.

### The Sparse Index

Kafka indexes **only one entry per ~4 KB of log data**:

```
Log:   [0][1][2]...[127]   [128][129]...[255]   [256]...
        └─4KB──┘              └──4KB───┘          └─4KB...
        
Index: [0 → pos 0]          [128 → pos 4096]    [256 → pos 8192]
```

**Index entry format:**
```
[relativeOffset: int32][filePosition: int32]
Total: 8 bytes
```

**Absolute offset:** The globally unique, monotonically increasing message ID within a partition. Starts at 0, counts up forever. This is what consumers track their position with (`kafka-consumer-groups.sh` shows this). Stored as `int64`.

**relativeOffset = absolute offset - segment base offset**

Example: In segment `00000000001000000.log` (base offset = 1,000,000):
- Absolute offset 1,000,128 → relativeOffset = 128
- Absolute offset 1,000,256 → relativeOffset = 256

Why relative? `int32` (max ~2.1 billion) instead of `int64` — saves 4 bytes per index entry. Max records in a 1GB segment is ~1 million, well within int32 range. The base offset is always known from the filename, so absolute = base + relative.

### Index Entry Spacing and the "4KB → 128" Relationship

Kafka creates one index entry per `index.interval.bytes` (default 4096 bytes) of log data written.

```
If average message size = 32 bytes:
  4096 bytes / 32 bytes = 128 messages between index entries
  → Index: [0→0] [128→4096] [256→8192] [384→12288]

If average message size = 1024 bytes (1KB):
  4096 / 1024 = 4 messages between index entries
  → Index: [0→0] [4→4096] [8→8192]
```

The "4KB" is bytes of log data, not number of messages. The offset gap between entries depends on your average message size.

### Binary Search Lookup (O(log n))

To find offset 1,000,150:

1. **Compute segment:** Broker maintains sorted list of base offsets in memory. Binary search: largest base_offset ≤ 1,000,150 → segment **1,000,000**. Open `00000000001000000.log` and `00000000001000000.index`.

2. **Load index via mmap (instant):** mmap doesn't read the file — it creates a virtual memory mapping. When you access index bytes, the OS loads only the pages you touch on demand (page fault). After warm-up, index pages are in page cache and access is ~1ns.

3. **Binary search index for largest relativeOffset ≤ (1,000,150 - 1,000,000) = 150:**
   ```
   Index: [0→0] [128→4096] [256→8192] [384→12288]
   Target: relOff=150
   Step 1: mid=1, relOff=128 ≤ 150 → move left boundary up
   Step 2: mid=2, relOff=256 > 150 → move right boundary down
   Result: entry [128 → pos 4096]
   ```

4. **Sequential scan** from log byte position 4096, reading record headers until absolute offset 1,000,150 is found. Max scan distance: ~4KB.

**Complexity:**
- Binary search: O(log n) where n = index entries
- Sequential scan: O(k) where k = records per 4 KB (constant)
- Total: O(log n + k) ≈ O(log n)

**Concrete numbers:** 1 million records, 4 KB indexing:
- Index entries: 250K (if 1KB messages → 250K entries; if 32B messages → 31K entries)
- Binary search: log₂(250K) ≈ 18 comparisons on mmap'd memory
- Sequential scan: ≤ 4 records for 1KB messages
- **Total: 18 array reads + 4 record reads** vs 1M record reads without indexing

### Why mmap? Full Example

**Without mmap (using `read()`):**

```go
// 3 consumers all searching the same 500KB index file simultaneously:
buf1 := make([]byte, 500*1024)  // 500KB allocated in heap (goroutine 1)
buf2 := make([]byte, 500*1024)  // another 500KB (goroutine 2)
buf3 := make([]byte, 500*1024)  // another 500KB (goroutine 3)
// 1.5MB heap allocated, 3 separate read() syscalls, 3 copies of same data
```

**With mmap:**

```go
// Once at segment open:
mmap, _ := syscall.Mmap(fd, 0, 500*1024, syscall.PROT_READ, syscall.MAP_SHARED)
// Returns instantly — no data read yet, 0 bytes allocated in heap

// Goroutine 1 accesses mmap[0]:
//   → page fault → OS loads 4KB from disk to physical page #9000
//   → mmap[0] now backed by physical page #9000
// Goroutine 2 accesses mmap[0]:
//   → page already in RAM (physical page #9000)
//   → reads directly, no syscall, no copy
// Goroutine 3 accesses mmap[0]:
//   → same physical page #9000
```

All goroutines share the same physical RAM pages. Zero heap allocation, zero redundant copies.

**Benefits of mmap:**
- No explicit `read()` syscalls during binary search
- OS loads only the pages actually accessed (4KB granularity)
- `MAP_SHARED`: multiple goroutines share the same physical pages — one copy of the index in RAM regardless of consumer count
- Index survives process memory pressure: OS can page it out and page it back in transparently

---

## The Time Index

Used for time-based seeks (`--offset-by-timestamp` in CLI tools):

**Format:**
```
[timestamp: int64][relativeOffset: int32]
Total: 12 bytes per entry
```

Each entry maps a timestamp to the relativeOffset of the first batch written after that timestamp. Entries are monotonically increasing in both timestamp and offset, written at the same ~4KB interval as the offset index.

**Concrete example — a 5-minute segment:**

```
Segment base offset: 1,000,000

.timeindex contents:
[ts=10:00:58.000, relOff=127]   ← at relOff 127, we crossed a 4KB boundary
[ts=10:01:58.000, relOff=255]
[ts=10:02:58.000, relOff=383]
[ts=10:03:58.000, relOff=511]
```

**Query: "All messages from 10:01:30.000 onwards"**

```
1. Convert "10:01:30" → unix ms: 1705315290000

2. Binary search .timeindex for largest ts ≤ 1705315290000:
     [10:00:58 ≤ 10:01:30] → candidate
     [10:01:58 > 10:01:30] → too far
   → Entry: [10:00:58, relOff=127]

3. Absolute offset = 1,000,000 + 127 = 1,000,127

4. Read forward from offset 1,000,127
   Skip records where record.timestamp < 10:01:30
   First matching record found after a small linear scan
```

**CreateTime vs LogAppendTime:**

```
CreateTime (default, bit 3 = 0):
  Timestamp = set by producer when message was created.
  Problem: Producer clock may be skewed. Old data backfill produces records
           with old timestamps — they may be immediately deleted by retention.

LogAppendTime (bit 3 = 1, set in attributes field):
  Timestamp = set by broker when the batch was appended to the log.
  Broker clock is authoritative, always monotonically increasing.
  Used when you need deterministic ordering by arrival time.
```

**Multiple records with the same timestamp:** Not a problem. The time index is sparse — it points to the closest safe lower bound. After the binary search hit, the broker does a linear forward scan checking each record's actual timestamp. If 100 records share the same timestamp, the scan finds all of them correctly.

**Why separate from the offset index?** The offset index maps relativeOffset → bytePosition. The time index maps timestamp → relativeOffset. Different key types, different query patterns. Separate files = each can be independently binary-searched.

---

## RecordBatch Format — Complete Byte Layout (Magic Byte 2)

### The Full Wire/Disk Format

```
┌──────────────────────────────────────────────────────────────┐
│ baseOffset (int64, 8 bytes)                                   │
│   - Offset of the first record in this batch                 │
├──────────────────────────────────────────────────────────────┤
│ batchLength (int32, 4 bytes)                                  │
│   - Total byte length from partitionLeaderEpoch to end       │
├──────────────────────────────────────────────────────────────┤
│ partitionLeaderEpoch (int32, 4 bytes)                         │
│   - Used for fencing stale leaders (Phase 7)                 │
├──────────────────────────────────────────────────────────────┤
│ magic (int8, 1 byte)                                          │
│   - Must be 2 (identifies this format version)               │
├──────────────────────────────────────────────────────────────┤
│ crc (int32, 4 bytes)                                          │
│   - CRC32C of everything AFTER this field                    │
├──────────────────────────────────────────────────────────────┤
│ ↓ CRC starts covering from here ↓                            │
├──────────────────────────────────────────────────────────────┤
│ attributes (int16, 2 bytes)                                   │
│   - Bit 0-2: Compression (0=none, 1=gzip, 2=snappy, ...)    │
│   - Bit 3: Timestamp type (0=CreateTime, 1=LogAppendTime)   │
│   - Bit 4: Is transactional (1=yes)                          │
│   - Bit 5: Is control batch (1=yes, used for txn markers)   │
├──────────────────────────────────────────────────────────────┤
│ lastOffsetDelta (int32, 4 bytes)                              │
│   - (last record offset - baseOffset)                        │
│   - Allows quick calculation of batch size in offsets        │
├──────────────────────────────────────────────────────────────┤
│ baseTimestamp (int64, 8 bytes)                                │
│   - Timestamp (ms since epoch) of the first record           │
├──────────────────────────────────────────────────────────────┤
│ maxTimestamp (int64, 8 bytes)                                 │
│   - Timestamp (ms since epoch) of the last record            │
│   - Used for time-based retention and seeking                │
├──────────────────────────────────────────────────────────────┤
│ producerId (int64, 8 bytes)                                   │
│   - Unique ID for idempotent/transactional producers         │
│   - Set to -1 if not using idempotence                       │
├──────────────────────────────────────────────────────────────┤
│ producerEpoch (int16, 2 bytes)                                │
│   - Incremented on producer restart (fencing)                │
│   - Set to -1 if not using idempotence                       │
├──────────────────────────────────────────────────────────────┤
│ baseSequence (int32, 4 bytes)                                 │
│   - Sequence number of the first record (for dedup)          │
│   - Set to -1 if not using idempotence                       │
├──────────────────────────────────────────────────────────────┤
│ recordCount (int32, 4 bytes)                                  │
│   - Number of records in this batch                          │
├──────────────────────────────────────────────────────────────┤
│ records[] (variable length)                                   │
│   - Array of varint-length-prefixed Record structures        │
└──────────────────────────────────────────────────────────────┘

Total header size: 61 bytes (before records)
```

### Field-by-Field Explanation

**baseOffset:** Producer sets this to 0 (doesn't know the real offset yet). The broker overwrites it with the actual partition offset when appending to the log. `rec0 = baseOffset`, `rec1 = baseOffset+1`, etc.

**batchLength:** Byte length from `partitionLeaderEpoch` to end of `records[]`. Does NOT include the leading 12 bytes (`baseOffset` + `batchLength` itself). Reader: read 8+4 bytes, then read exactly `batchLength` more bytes = complete batch.

**partitionLeaderEpoch:** Monotonically increasing counter, incremented each time a new leader is elected. Stamped on every batch by the writing leader. If a stale old leader reconnects and tries to write, the current leader sees a stale epoch → rejects the write. Prevents split-brain data corruption.

**magic (int8):** Format version. 0=original, 1=added timestamps, 2=current (transactions, idempotence, varints). Broker checks magic first to select the correct decoder.

**CRC (int32):** CRC32C checksum. Covers all bytes from `attributes` to end of `records[]`. Detected on every disk read — if computed CRC ≠ stored CRC, the batch is corrupt (silent disk corruption, bit flip, etc.).

**lastOffsetDelta:** `last_record_offset - baseOffset`. Lets broker quickly compute the last absolute offset in the batch without decoding records: `lastAbsoluteOffset = baseOffset + lastOffsetDelta`.

**baseTimestamp + maxTimestamp:** Individual records store `timestampDelta = (record.ts - baseTimestamp)`. Typical intra-batch timestamps are milliseconds apart → delta encodes as 1-2 bytes (varint) vs 8 bytes for full int64. `maxTimestamp` is used for time-based retention and `.timeindex` entries.

**producerId + producerEpoch + baseSequence:** Idempotent producer fields. Broker tracks expected next sequence per `(producerId, epoch)` pair. If a retry sends the same batch, broker sees the sequence already processed → returns OK without re-writing. If a sequence gap appears → error, records were lost. Set to `-1` when not using idempotence.

### Why CRC Comes AFTER Attributes

The CRC32C checksum **covers all data after itself**:

```
[baseOffset][batchLength][epoch][magic][CRC][← checksum starts here →][attributes][...][records]
                                         ↑
                                   Checksum cannot
                                   include itself!
```

**Why?** When writing, you don't know the CRC value until you've serialized all the data. When reading, you calculate CRC over bytes `[CRC+4:]` and compare.

### The `attributes` Bit Field Breakdown

Multiple boolean/enum values are packed into a single int16 to save space. Each group of bits encodes one logical field:

```
Bit layout (int16 = 16 bits):
┌─────────────────────────────────────────┐
│15 14 13 12 11 10  9  8  7  6  5  4  3  2  1  0│
│                         │  │  │  └──┴──┴─ Compression type (3 bits)
│                         │  │  └─────────── Timestamp type (1 bit)
│                         │  └────────────── Is transactional (1 bit)
│                         └───────────────── Is control batch (1 bit)
└─────────────────────────────────────────┘

Reading in Go:
  compression     := attributes & 0x07           // bits [2:0]
  timestampType   := (attributes >> 3) & 0x01    // bit 3
  isTransactional := (attributes >> 4) & 0x01    // bit 4
  isControl       := (attributes >> 5) & 0x01    // bit 5
```

**Compression values:**
- `000` (0) = None — raw bytes, zero CPU cost
- `001` (1) = GZIP — best ratio (~60%), ~50 MB/s speed
- `010` (2) = Snappy — medium ratio (~25%), ~250 MB/s
- `011` (3) = LZ4 — medium ratio (~25%), ~500 MB/s (best for high throughput)
- `100` (4) = ZSTD — best ratio with tunable speed, modern recommendation

Compression applies to the entire `records[]` block as one unit, not per-record. Compressing many records together gives far better ratios than individual compression.

**isTransactional:** Batch is part of a producer transaction. Consumers with `isolation.level=read_committed` skip these batches until they see a commit marker (a control batch).

**isControl:** This is a system batch (transaction commit or abort marker). Consumers must read and process it to update transaction state, but not deliver it to application code.

### Kafka Transactions

Transactions allow atomic writes across multiple partitions — either all writes commit or none do.

**Why needed:** In stream processing, the pattern is:
```
Read from topic A → Process → Write to topic B → Commit offset A
```
If the process crashes after writing to B but before committing offset A, it reprocesses and writes to B again → **duplicate**. Transactions make the write + offset commit atomic.

```go
producer.beginTransaction()
producer.send("topic-B", processedRecord)  // isTransactional=1 stamped on batch
producer.commitTransaction()               // writes a control batch (commit marker)
// OR producer.abortTransaction()          // writes abort marker, data invisible
```

**How isolation works:**
- `read_uncommitted` (default): consumers see all batches immediately, including mid-transaction and aborted data
- `read_committed`: consumers buffer `isTransactional=1` batches and only deliver them after seeing the commit marker. Aborted batches are discarded.

**Crash safety:** A transaction coordinator broker tracks active transactions with a heartbeat timeout. If the producer dies mid-transaction, the coordinator writes an abort marker after the timeout. `read_committed` consumers never see partial data.

**Example:** `attributes = 0b0000000000010010 = 0x0012`
- bits[2:0] = `010` = Snappy compression
- bit[3] = `1` = LogAppendTime
- bit[4] = `0` = not transactional
- bit[5] = `0` = not a control batch

---

## Individual Record Format (Inside a Batch)

Records within a batch use **varint encoding** to save space:

```
┌──────────────────────────────────────────────────────────────┐
│ length (varint)                                               │
│   - Byte length of the rest of this record                   │
├──────────────────────────────────────────────────────────────┤
│ attributes (int8, 1 byte)                                     │
│   - Reserved, currently always 0                             │
├──────────────────────────────────────────────────────────────┤
│ timestampDelta (varlong, zigzag-encoded)                      │
│   - Delta from batch baseTimestamp                           │
│   - Usually small (ms within a batch), compresses well       │
├──────────────────────────────────────────────────────────────┤
│ offsetDelta (varint, zigzag-encoded)                          │
│   - Delta from batch baseOffset                              │
│   - Sequential (0, 1, 2, ...), compresses to 1 byte each    │
├──────────────────────────────────────────────────────────────┤
│ keyLength (varint, -1 = null)                                 │
├──────────────────────────────────────────────────────────────┤
│ key (bytes)                                                   │
├──────────────────────────────────────────────────────────────┤
│ valueLength (varint, -1 = null tombstone)                     │
├──────────────────────────────────────────────────────────────┤
│ value (bytes)                                                 │
├──────────────────────────────────────────────────────────────┤
│ headersCount (varint)                                         │
├──────────────────────────────────────────────────────────────┤
│ headers[] (array of Header)                                   │
│   Each header:                                                │
│     - keyLength (varint)                                      │
│     - key (bytes, UTF-8)                                      │
│     - valueLength (varint)                                    │
│     - value (bytes)                                           │
└──────────────────────────────────────────────────────────────┘
```

**Why deltas?**

Records within a batch share the batch header's `baseOffset` and `baseTimestamp`. Each record only stores the *difference*:

```
Batch: baseOffset=5000, baseTimestamp=10:00:00.000 (unix ms)

rec0: offsetDelta=0, timestampDelta=0   → absolute offset=5000, ts=10:00:00.000
rec1: offsetDelta=1, timestampDelta=5   → absolute offset=5001, ts=10:00:00.005
rec2: offsetDelta=2, timestampDelta=12  → absolute offset=5002, ts=10:00:00.012
rec3: offsetDelta=3, timestampDelta=15  → absolute offset=5003, ts=10:00:00.015
```

`offsetDelta` is always 0,1,2,3... → encodes to 1 byte each as varint (< 128).
`timestampDelta` is milliseconds within a batch → typically 0-100ms → 1-2 bytes vs 8 bytes for full int64.
Savings per record: ~13 bytes (7 bytes offsetDelta + 6 bytes timestampDelta).

**keyLength = -1:** Null key → broker routes message to any partition (round-robin, no hashing).

**valueLength = -1 (tombstone):** Signals "delete all previous records with this key" for log compaction. A record with null value is never delivered to consumers — it's a deletion marker.

**headers[]:** User-defined key-value metadata, separate from the message value. Common uses:
- Distributed tracing: `"X-Trace-ID" → "abc-def-123"` (read by tracing framework, invisible to app)
- Schema version: `"schema-version" → "5"` (read by deserializer)
- Source service: `"X-Service" → "checkout"` (read by consumer routing logic)

**Encoded size example:**

```
key="user123" (7 bytes), value={"action":"click","timestamp":1234567890} (45 bytes)
First record in batch: offsetDelta=0, timestampDelta=0, no headers

Field               Size        Reason
─────────────────────────────────────────────────────
length              1 byte      varint(58) — total is 58 bytes < 128, fits in 1 byte
attributes          1 byte      always 0 currently
timestampDelta      1 byte      varint(0) — same timestamp as batch
offsetDelta         1 byte      varint(0) — first record in batch
keyLength           1 byte      varint(7) — 7 < 128
key "user123"       7 bytes
valueLength         1 byte      varint(45) — 45 < 128
value               45 bytes
headersCount        1 byte      varint(0)
─────────────────────────────────────────────────────
Total:              59 bytes

vs batch header:    61 bytes (paid once for the whole batch)

With 1000 such records:
  Batch header: 61 bytes (0.1% overhead)
  Records:      1000 × 59 = 59,000 bytes
  Total:        59,061 bytes for 1000 messages = 59 bytes per message amortized
```

If `timestampDelta` stored full int64 instead: +7 bytes per record × 1000 records = 7KB extra per batch.

---

## Segment Rolling Policy

### When to Roll a Segment

A new segment is created when **either** condition is met:

1. **Size-based:** `log.segment.bytes` exceeded (default 1 GB)
2. **Time-based:** `log.roll.ms` exceeded (default 7 days)

**Why both?**
- High-throughput topic: rolls every 1 GB (may be hourly)
- Low-throughput topic: rolls every 7 days (may be only 100 MB)

**Why rolling matters:**
1. **Deletion granularity:** Retention deletes whole segments. A 1-day-old record in a 100 GB segment can't be deleted until the entire segment ages out. Smaller segments = finer granularity.
2. **Recovery time:** On broker restart, Kafka rebuilds indexes by scanning segment files. Only the last (active) segment needs rebuilding — all closed segments have stable indexes. Smaller active segments = faster restart.
3. **Compaction:** Log compaction operates on closed segments only (can't compact while writing).

### Active vs Closed Segments

**Active segment:** The single segment currently being written to per partition.
- Has an open file descriptor for appending
- Its .index and .timeindex are being incrementally written
- Cannot be deleted: OS won't let you delete a file with open fds; Kafka enforces this at app level too
- Cannot be compacted: compaction would conflict with concurrent appends (moving target problem)
- There is exactly **one** active segment per partition at any time

**Closed segments:** All segments except the active one.
- .log file is sealed (read-only)
- .index and .timeindex are complete and mmap'd
- Eligible for deletion if older than retention
- Eligible for compaction if `cleanup.policy=compact`
- A partition may have hundreds of closed segments

**Rolling = atomically transitioning active → closed and creating a new active:**

```go
func (l *Log) rollSegment() {
    // 1. Close the current active segment's write fd
    l.activeSegment().close()
    // 2. Create a new segment starting at (lastOffset + 1)
    newBase := l.nextOffset()
    l.segments[newBase] = openNewSegment(l.dir, newBase)
    // 3. The new segment is now the active one
}
```

---

## Retention: Time vs Size

### Time-Based Retention (`log.retention.ms`)

**Who sets this:** The topic admin (operator), not the application developer:
```bash
# Set at creation time
kafka-topics.sh --create --topic orders --config retention.ms=86400000  # 1 day

# Change on existing topic
kafka-configs.sh --alter --topic orders --add-config retention.ms=604800000  # 7 days
```

Default: 7 days (604,800,000 ms)

**Algorithm:**
```
for each closed segment (oldest first):
    if segment.maxTimestamp < (now - retentionMs):
        delete all three files (.log, .index, .timeindex)
        remove from in-memory segment list
    else:
        break  ← segments are ordered; once one survives, all newer ones survive too
```

The `break` makes deletion O(deleted_count), not O(all_segments).

**What `maxTimestamp` is:** The highest timestamp value across all records in the segment. Stored as the last entry in the `.timeindex` file and tracked in memory. Equivalent to the `maxTimestamp` field of the last RecordBatch in the segment.

**Why maxTimestamp, not file creation time:**

**Backfilling** = producing historical events into Kafka with their original timestamps (not the current time). Common scenarios: system migrations, disaster recovery replay, importing 2 years of sensor readings. The records are produced today but carry timestamps from the past.

```
Scenario: backfilling 3-month-old order data on Apr 1, 2024.
  Records have timestamp = Jan 1, 2024 (original order time)
  Segment file created = Apr 1, 2024 (when broker received them)

  Using file creation time: retention check = Apr 1 + 7 days = Apr 8
    → Won't delete for another week, even though data is 3 months old
  Using maxTimestamp = Jan 1: retention check = Jan 1 + 7 days = Jan 8 < Apr 1
    → Deletes immediately (correct — data is 3 months old)
```

**Backfill risk:** Backfilled data with old timestamps and `cleanup.policy=delete` may be immediately deleted before consumers process it. Fix: use `LogAppendTime` for backfill topics, or temporarily increase `retention.ms`.

**How many records can one segment hold:**
```
log.segment.bytes = 1GB (default)

Avg record size 100B  → ~10 million records per segment
Avg record size 1KB   → ~1 million records per segment
Avg record size 100KB → ~10,000 records per segment
```

Tune `log.segment.bytes` smaller for finer deletion granularity at the cost of more files.

**Example:**
```
Segment 0: maxTimestamp = Jan 1, 2024 00:00
Segment 1: maxTimestamp = Jan 8, 2024 00:00
Now: Jan 10, 2024 00:00
Retention: 7 days

Segment 0: Jan 1 + 7 days = Jan 8 < Jan 10 → DELETE
Segment 1: Jan 8 + 7 days = Jan 15 > Jan 10 → KEEP (break)
```

### Size-Based Retention (`log.retention.bytes`)

Default: -1 (unlimited)

**Algorithm:**
```
totalSize = sum(segment.size for all segments)
while totalSize > retentionBytes and closed_segments > 1:
    delete oldest closed segment
    totalSize -= deleted_segment.size
```

**Use case:** Capping disk usage per partition. Example: 100 GB per partition → with 1000 partitions, max 100 TB per broker.

### Log Compaction (`cleanup.policy=compact`)

Instead of deleting by time, compaction keeps only the **latest value per key**:

```
Before compaction (offsets 0-5):
  offset 0: key="user:1" value="name:Alice"
  offset 1: key="user:2" value="name:Bob"
  offset 2: key="user:1" value="name:Alice-Updated"   ← update
  offset 3: key="user:3" value="name:Carol"
  offset 4: key="user:2" value="name:Bob-Updated"     ← update
  offset 5: key="user:1" value=null                   ← tombstone (delete)

After compaction:
  offset 3: key="user:3" value="name:Carol"
  offset 4: key="user:2" value="name:Bob-Updated"
  [offsets 0,1,2 deleted — superseded]
  [offset 5 eventually deleted — tombstone removed after delete.retention.ms]
```

**How compaction works:**
1. Background compactor thread reads all closed segments
2. Builds a hashmap: `key → highest_offset_seen_for_that_key`
3. Second pass: copies records to new files, skipping records where a later offset exists for that key
4. Replaces old segment files with new compacted files
5. Rebuilds `.index` and `.timeindex` for the new files

**Index rebuilding (recovery + compaction):** Kafka rebuilds the sparse offset and time indexes by scanning the `.log` file, reading each RecordBatch header (`baseOffset`, `batchLength`, `maxTimestamp`), and recreating index entries every 4KB. Only the active segment (and newly compacted segments) need rebuilding — closed segments with intact indexes are loaded via mmap as-is.

### Oldest Segment — Storage and Retrieval

Kafka maintains a sorted in-memory structure of all segments per partition (ordered by base offset):

```go
// Conceptually:
type Log struct {
    segments []LogSegment  // sorted by baseOffset ascending
    // segments[0] = oldest, segments[len-1] = active
}
```

On disk: just files sorted alphabetically by name (= sorted by base offset due to zero-padding).

**Loading on broker startup:**
```go
1. ReadDir(partitionDir) → list of .log filenames
2. Parse filename → extract base offset (parse "00000000004096.log" → 4096)
3. Sort by base offset
4. For each segment: open .log fd, mmap .index and .timeindex
5. Last segment = active (may need index rebuild if broker crashed mid-write)
6. All others = closed (indexes trusted as complete)
```

**Finding oldest closed segment:**
```
segments[0] = oldest
segments[1] = next oldest
...
segments[len-2] = newest closed
segments[len-1] = active
```

The deletion loop starts at `segments[0]` and walks forward until a segment is too new to delete, then stops.

### Combined Retention

Both can be set. **Whichever triggers first wins:**

```
log.retention.ms=7 days
log.retention.bytes=100 GB

Scenario 1: Topic hits 100 GB in 3 days → DELETE (size trigger)
Scenario 2: Topic only reaches 50 GB after 7 days → DELETE (time trigger)
```

---

## What We Built in Phase 2

- `storage/record.go`: RecordBatch and Record structures, full encoding/decoding
- `storage/index.go`: Sparse offset index and time index with binary search
- `storage/segment.go`: Segment management (log file + indexes)
- `storage/log.go`: Log (partition) with segment rolling and retention
- `docs/02-storage-engine.md`: This document

**Next:** Phase 3 will wire these Logs to Topics and Partitions, and add CreateTopics API support.
