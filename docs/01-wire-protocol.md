# Phase 1: Wire Protocol — The Foundation

## Overview

This document explains every conceptual choice behind Kafka's wire protocol — the binary communication format between clients and brokers. Understanding this layer is critical because it's the foundation upon which everything else in Kafka is built.

---

## Why Not HTTP/JSON?

### The Performance Case

When Apache Kafka was designed in 2010 at LinkedIn, the team faced a hard requirement: **millions of messages per second on commodity hardware**. Let's quantify why HTTP/JSON couldn't meet this goal:

**JSON parsing overhead:**
- Every field in a JSON object requires string key parsing
- Numbers are encoded as ASCII strings ("12345" = 5 bytes instead of 4 bytes for an int32)
- Each field allocation triggers heap allocations (in languages without escape analysis)
- A modern JSON parser achieves ~300 MB/s throughput — sounds fast, but that's only ~3M small messages/sec

**HTTP header bloat:**
```
POST /produce HTTP/1.1
Host: kafka.example.com
Content-Type: application/json
Content-Length: 142
Connection: keep-alive
User-Agent: kafka-client/1.0
Accept: */*

[... 200+ bytes of headers for a 100-byte payload]
```

For a 100-byte message, HTTP headers can double the wire size. At 10 Gbps network capacity, that's **5 Gbps wasted on metadata**.

**Note:** You could prefix JSON with a size too — `[int32: length][json bytes]`. That solves buffer allocation but not parsing cost. All the string scanning, field-name comparison, and number conversion overhead remains. The size prefix is necessary but not sufficient.

**Why binary framing wins:**

```
[4 bytes: length][payload bytes]
```

A single `read(fd, buf, 4)` syscall tells you **exactly** how many bytes to read next. The kernel can:
1. DMA the exact payload size into a pre-allocated buffer
2. Skip string parsing entirely
3. Enable zero-copy transfer from NIC → kernel → app buffer (with proper alignment)

**Measured impact:** Binary framing reduces CPU usage by ~40% and increases throughput by ~2-3x compared to HTTP/JSON at high message rates.

### Zero-Copy I/O: Write Path vs Read Path

Zero-copy means the CPU is never involved in moving bytes — the kernel hands a buffer descriptor directly to the NIC.

**Normal I/O (4 copies, CPU involved at each step):**
```
Disk → kernel page cache → CPU copies to app buffer → CPU copies to socket buffer → NIC → wire
```

**Zero-copy with `sendfile()` (0 CPU copies):**
```
Disk → kernel page cache ──────────────────────────────→ NIC → wire
                          (kernel hands DMA descriptor to NIC directly)
```

**Why zero-copy only applies to the read path:**

| Path | Zero-copy? | Why |
|------|-----------|-----|
| Producer → Broker (write) | No | Broker must validate CRC, check topic exists, decode headers — CPU must touch every byte |
| Broker → Consumer (fetch) | Yes | Data is already validated on disk in binary format. `sendfile()` sends it as-is |
| Leader → Follower (replicate) | Yes | Same as fetch — pre-validated binary data on disk |

The write path requires CPU involvement by definition (validation, routing, storage). Zero-copy is purely a read optimization.

**DMA (Direct Memory Access):** The NIC is a hardware component with its own DMA controller. When the kernel says "send bytes from this memory address", the DMA controller reads from RAM and transmits independently. The CPU is free to do other work during the transfer. This is what "without CPU involvement" means — not that no code runs, but that no CPU cycles are spent on the data movement itself.

---

## The Request Frame — Byte by Byte

Every Kafka request follows this exact wire format:

```
┌─────────────────────────────────────────────────────────────┐
│ Bytes 0-3:   int32    Frame Length (N)                      │
├─────────────────────────────────────────────────────────────┤
│ Bytes 4-5:   int16    API Key (e.g., 0=Produce, 1=Fetch)   │
├─────────────────────────────────────────────────────────────┤
│ Bytes 6-7:   int16    API Version                           │
├─────────────────────────────────────────────────────────────┤
│ Bytes 8-11:  int32    Correlation ID                        │
├─────────────────────────────────────────────────────────────┤
│ Bytes 12-13: int16    Client ID String Length (or -1=null) │
├─────────────────────────────────────────────────────────────┤
│ Bytes 14-M:  bytes    Client ID String (UTF-8)             │
├─────────────────────────────────────────────────────────────┤
│ Bytes M-N:   bytes    API-Specific Payload                  │
└─────────────────────────────────────────────────────────────┘
```

### Field-by-Field Breakdown

**Frame Length (int32, big-endian):**
- The total byte count of **everything that follows** (not including itself)
- Allows the receiver to allocate exactly the right buffer size
- Max: 2^31-1 = 2 GB (Kafka enforces a lower default limit of 1 MB)

**API Key (int16):**
- Identifies which Kafka API this request targets
- Examples: 0=Produce, 1=Fetch, 3=Metadata, 18=ApiVersions
- Using an integer instead of a string saves 10-20 bytes per request
- The broker reads bytes [4-5] first and immediately dispatches to the correct handler via a `switch` statement — no URL routing, no string matching, constant time

**API Version (int16):**
- Critical for backward compatibility
- A client running version 0.10 can talk to a broker running version 2.8 because the broker supports multiple versions of each API
- The broker's response uses the **same version** the client requested

**Correlation ID (int32):**
- Client-generated unique ID for this request
- Echoed back in the response so the client can match async responses to requests
- Enables pipelining (explained below)

**Client ID (nullable string):**
- Optional identifier for the client application (e.g., "my-producer-app")
- Used for logging, metrics, and quota enforcement
- Format: int16 length (-1 = null) + UTF-8 bytes

---

## The Response Frame — Byte by Byte

Responses are simpler because the broker doesn't need to identify itself:

```
┌─────────────────────────────────────────────────────────────┐
│ Bytes 0-3:   int32    Frame Length (N)                      │
├─────────────────────────────────────────────────────────────┤
│ Bytes 4-7:   int32    Correlation ID (matches request)      │
├─────────────────────────────────────────────────────────────┤
│ Bytes 8-N:   bytes    API-Specific Response Payload         │
└─────────────────────────────────────────────────────────────┘
```

The correlation ID is the **only** field needed to route the response back to the waiting request handler in the client.

---

## Correlation IDs and Request Pipelining

### The Problem: Head-of-Line Blocking

Without pipelining, a naive client would:
1. Send Request A
2. Block waiting for Response A
3. Send Request B
4. Block waiting for Response B

If each request takes 1ms of network RTT, throughput is capped at **1000 requests/second** — unacceptable for a high-throughput system.

### The Solution: In-Flight Request Pipeline

```
Client Timeline:
─────────────────────────────────────────────────────────────►
Send Req A (correlationId=1)
  |
  ├── Send Req B (correlationId=2)  [don't wait for A!]
  |     |
  |     ├── Send Req C (correlationId=3)  [don't wait for B!]
  |     |     |
  |     |     └── Recv Resp A (correlationId=1)  [in order]
  |     |
  |     └── Recv Resp B (correlationId=2)  [in order]
  |
  └── Recv Resp C (correlationId=3)  [in order]
```

**How it works:**
1. Client maintains a **queue** (not a map) of pending requests in send order
2. Each request gets a unique, monotonically increasing ID
3. Client sends requests without blocking
4. Responses always arrive in the same order as requests (TCP guarantees this)
5. Client pops from the front of the queue, verifies the correlationId matches (sanity check), delivers the response

**Why FIFO and not random order:** TCP guarantees in-order byte delivery on a single connection. If you send bytes for Req A then Req B, the broker receives them in that order and sends Resp A then Resp B in that order. The correlationId is a safety assertion, not a lookup key. Using a queue (O(1) dequeue) is more efficient than a hashmap (O(1) but with hashing overhead).

### Bandwidth-Delay Product

Why can one TCP connection sustain 100+ in-flight requests?

```
Bandwidth × RTT = how much data can be "in the pipe" simultaneously

10 Gbps link × 1 ms RTT = (10×10⁹ / 8) × 0.001 = ~1.25 MB in-flight
```

Think of the network as a physical pipe between client and broker. At any moment, ~1.25 MB of data is traveling through it. Without pipelining, you send one request and wait — the pipe is 99.9% empty. With pipelining, you keep filling the pipe:

```
Client → [req1][req2][req3]...[req500] → Broker
Client ← [resp1][resp2]...[resp490]   ← Broker
```

Now both directions of the 10 Gbps link are saturated.

**Impact:** A single TCP connection can have **100+ in-flight requests** simultaneously, saturating the network and achieving near-maximum throughput.

### Connection Model

The Kafka client library maintains **one TCP connection per broker**, reused for all requests:

```
KafkaProducer instance
  ├── Broker 1 (conn on fd=5): all Produce/Fetch/Metadata for broker1
  ├── Broker 2 (conn on fd=6): all requests for broker2
  └── Broker 3 (conn on fd=7): all requests for broker3
```

Each `KafkaProducer` or `KafkaConsumer` instance has its own **private connection pool** — there is no global shared pool. This means:
- Creating 10 producer instances in one process opens 10 × (broker count) TCP connections
- Creating one instance and reusing it is the correct pattern
- Connection establishment (TCP handshake + ApiVersions exchange) is expensive; amortize it

Inside the client, a single background goroutine/thread reads responses from each connection and dispatches them to the correct caller via the pending request queue. The calling goroutine blocks on a channel/future waiting for its specific response.

---

## API Versioning: Never Break Backward Compatibility

### The Versioning Contract

Every Kafka API supports **multiple versions simultaneously**. The broker advertises supported version ranges via the `ApiVersions` response (shown here as pseudocode — the actual wire format is binary, not JSON):

```
ApiVersions Response (binary on wire):
  [int32: number of entries = 3]
  [int16: apiKey=0][int16: minVersion=0][int16: maxVersion=9]   // Produce
  [int16: apiKey=1][int16: minVersion=0][int16: maxVersion=12]  // Fetch
  [int16: apiKey=3][int16: minVersion=0][int16: maxVersion=10]  // Metadata
```

### Version Negotiation Flow

This is an **application-layer handshake**, separate from and after the TCP 3-way handshake:

```
1. TCP SYN / SYN-ACK / ACK        ← TCP handshake (kernel, invisible to app)
2. [TCP connection established]
3. Client → ApiVersions(v0)        ← app handshake begins (v0 = universally supported by all brokers)
4. Broker → supported version ranges
5. Client picks: min(clientMax, brokerMax) for each API
6. Client → Produce(v7), Fetch(v11), etc.
```

The client always picks the highest version **it knows about**, capped by what the broker supports. An old client library that only knows up to Fetch v5 will use v5 even if the broker supports v12 — it can't use features it doesn't know about.

**Key insight:** Even if the broker adds 20 new fields to the Produce API in v9, an old client sending v3 requests gets v3 responses. The broker **translates** between versions internally.

### Example: Produce API Evolution

- **v0 (Kafka 0.8):** Basic produce with acks={0,1,all}
- **v3 (Kafka 0.11):** Added transactional support (ProducerId, ProducerEpoch)
- **v7 (Kafka 2.1):** Added per-partition leader epochs
- **v9 (Kafka 2.8):** Added tagged fields for extensibility

An old producer using v3 doesn't break when a new broker adds v9 — it just doesn't use the new features.

---

## Kafka's Type System

### Fixed-Size Integer Types

All integers are **big-endian** (network byte order):

```
INT8:   1 byte   [-128 to 127]
INT16:  2 bytes  [-32,768 to 32,767]
INT32:  4 bytes  [-2^31 to 2^31-1]
INT64:  8 bytes  [-2^63 to 2^63-1]
```

### Variable-Length Integers (Varints)

Introduced in Kafka 2.1 (KIP-482) to save space in hot paths:

**VARINT encoding** (zigzag + base-128):
- Small numbers (0-127) = 1 byte
- Larger numbers use additional bytes, with high bit as continuation flag

Zigzag remaps signed integers so small magnitudes (positive or negative) produce small values. Two's complement makes `-1` = `0xFFFFFFFF` — terrible for varints. Zigzag fixes this: `0→0, -1→1, 1→2, -2→3, 2→4`.

Example: `300` encodes as:
```
Zigzag(300) = (300 << 1) ^ (300 >> 31) = 600 ^ 0 = 600

600 in binary: 10 0101 1000
Split into 7-bit groups from LSB:
  bits[0-6]:  101 1000 = 88 = 0x58  → more bytes → 0x58 | 0x80 = 0xD8
  bits[7-13]: 000 0100 = 4           → last byte  → 0x04

Result: 0xD8 0x04  (2 bytes instead of 4 bytes for a plain int32)
```

**When to use:** RecordBatch fields, where most values are small deltas (offsetDelta, timestampDelta).

### Strings

**STRING (legacy, pre-KIP-482):**
```
[int16 length][-1 = null][UTF-8 bytes]
```

**COMPACT_STRING (KIP-482):**
```
[uvarint length+1][0 = null][UTF-8 bytes]
```

Saves 1 byte per string for strings ≤127 chars (most Kafka strings).

### Arrays

**ARRAY (legacy):**
```
[int32 count][-1 = null][elements...]
```

**COMPACT_ARRAY (KIP-482):**
```
[uvarint count+1][0 = null][elements...]
```

For a 3-element array, compact format saves 3 bytes (4-byte int32 → 1-byte uvarint).

### Nullable Types

Kafka distinguishes **null** (absent) from **empty** (present but zero-length):
- String length = -1 → null
- String length = 0 → "" (empty)
- This matters for optional fields vs default values

---

## The Request/Response Lifecycle

### End-to-End Flow

```
┌─────────────────────────────────────────────────────────────┐
│                         CLIENT                               │
├─────────────────────────────────────────────────────────────┤
│ 1. Application calls producer.send(record)                  │
│ 2. Kafka client library batches, compresses, serializes     │
│    (builds RecordBatch: CRC32C checksum, magic byte=2,      │
│     varint offsets, timestamps, optional compression)       │
│ 3. Encoder builds binary frame: length + header + payload   │
│ 4. write(socket, frame_bytes)                               │
│ 5. correlationId → pendingRequests map                      │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼ [TCP/IP network]
┌─────────────────────────────────────────────────────────────┐
│                    BROKER (OS Kernel)                        │
├─────────────────────────────────────────────────────────────┤
│ 6. NIC receives packet → DMA to kernel buffer               │
│ 7. TCP stack reassembles stream                             │
│ 8. read() syscall from broker app → kernel→userspace copy   │
│    (In Go: goroutine parks via epoll, OS thread picks up    │
│     other goroutines, same goroutine resumes when data      │
│     arrives — transparent to the application)               │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                   BROKER (Application)                       │
├─────────────────────────────────────────────────────────────┤
│ 9. Read 4-byte length prefix                                │
│ 10. Allocate buffer of exact size, read payload             │
│ 11. Decoder parses: APIKey → route to handler               │
│ 12. Handler processes (e.g., writes to log)                 │
│ 13. Encoder builds response                                 │
│ 14. write(socket, response_length + correlationId + payload)│
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼ [TCP/IP network]
┌─────────────────────────────────────────────────────────────┐
│                         CLIENT                               │
├─────────────────────────────────────────────────────────────┤
│ 15. read() receives response                                │
│ 16. Parse correlationId                                     │
│ 17. Lookup pendingRequests[correlationId] → complete future │
│ 18. Application receives acknowledgment                     │
└─────────────────────────────────────────────────────────────┘
```

### Latency Breakdown

Typical end-to-end latency for a single Produce request (same datacenter):

- Client serialization: ~10 µs
- TCP write + kernel processing: ~50 µs
- Network propagation (1 Gbps, 1 KB): ~10 µs
- Broker read + decode: ~20 µs
- Log write (page cache): ~100 µs
- Broker encode + TCP write: ~30 µs
- Network propagation: ~10 µs
- Client read + decode: ~20 µs

**Total: ~250 µs (0.25 ms)** — but this is for a **single request**. With pipelining and batching, amortized latency drops to ~50 µs per message.

**How batching + pipelining achieve ~50 µs:**

`fsync` has a fixed overhead (~1-2 ms on SSDs) for flushing data through the disk controller to stable storage. This fixed cost dominates for small writes:

```
Without batching: 1000 messages × 250 µs = 250,000 µs (one fsync per message)
With batching:    1 fsync for 1000 messages = 250 µs ÷ 1000 = 0.25 µs per message
```

The batch write time does increase with payload size, but for typical Kafka batches (<1 MB), the write time (~2 µs on SSD) is negligible compared to the fixed fsync overhead. Batching converts `N × fixed_overhead` into `1 × fixed_overhead + write_time`.

Pipelining amortizes the RTT similarly — while waiting for response A, you're already sending B, C, D. A 1 ms RTT divided across 1000 in-flight requests = 0.001 ms RTT cost per message.

---

## What a Broker Is

A broker is a **single server process** that acts as both storage engine and network server. A Kafka cluster is 3+ brokers running together.

```
┌─────────────────────────────────────────────┐
│               Broker Process                │
│                                             │
│  Network Layer                              │
│  ├── Acceptor (listens on port 9092)        │
│  ├── One goroutine per TCP connection       │
│  └── Request dispatch (switch on API key)  │
│                                             │
│  Storage Engine                             │
│  ├── Partition 0 log → /data/topic-p0/      │
│  ├── Partition 1 log → /data/topic-p1/      │
│  └── Segment files + offset index           │
│                                             │
│  Coordinator                                │
│  └── Consumer group state machines          │
│                                             │
│  Replication                                │
│  └── Follower fetch loops (pull from leader)│
└─────────────────────────────────────────────┘
```

**Partition leadership:** Every partition has one leader broker and zero or more follower brokers. Producers and consumers always talk to the leader. Followers exist only for fault tolerance:

```
Topic "orders", 3 partitions, replication-factor=3:

  Partition 0: Leader=Broker1, Followers=Broker2,Broker3
  Partition 1: Leader=Broker2, Followers=Broker1,Broker3
  Partition 2: Leader=Broker3, Followers=Broker1,Broker2
```

Load is spread across brokers because different partitions have different leaders. If a producer sends to partition 0, it connects to Broker1. If it accidentally connects to Broker2, Broker2 returns `NotLeaderForPartition` and the client retries.

### Rolling Upgrade Mechanics

"Rolling upgrade" means upgrading brokers one at a time without cluster downtime. This works because:

1. Old clients keep working against new brokers (API versioning)
2. Partition leadership can be transferred before restarting a broker

```
Step 1: Operator initiates graceful shutdown of Broker2
Step 2: Broker2 signals the controller: "I'm going down"
Step 3: Controller reassigns Broker2's partition leaders to followers:
          Partition 1 leader: Broker2 → Broker1 (or Broker3)
Step 4: Controller broadcasts new metadata to all brokers
Step 5: Clients get NotLeaderForPartition, fetch fresh metadata, reconnect
        (Downtime per client: ~1-3 retries, typically <100ms)
Step 6: Broker2 is now safe to restart with new version
Step 7: Broker2 rejoins as follower, catches up by replicating from leaders
Step 8: Optional: re-elect Broker2 as preferred leader for its partitions
```

**ISR (In-Sync Replicas):** A leader only ACKs a write when all replicas in the ISR have persisted it. This means when a leader fails over to a follower, no committed data is lost — the follower already has everything.

```
Producer (acks=all):
  → Broker1 (leader) writes
  → Broker2, Broker3 (followers) replicate
  → All ISR members confirmed
  → Broker1 ACKs to producer   ← only now is the write "committed"
```

## Why This Design Matters

1. **Binary framing enables zero-copy I/O:** The broker can use `sendfile()` to transfer log data from disk → NIC without CPU involvement (fetch/replication paths).

2. **Correlation IDs enable multiplexing:** One TCP connection can saturate a 10 Gbps link with concurrent requests.

3. **API versioning enables rolling upgrades:** You can upgrade brokers one-by-one without downtime because old clients keep working.

4. **Compact types reduce bandwidth:** At LinkedIn's scale (7 trillion messages/day), saving 2 bytes per message = **14 TB/day** less network traffic.

This protocol is the reason Kafka can achieve **2 million messages/second on a single broker** — every byte counts.

---

## What We Built in Phase 1

- `protocol/types.go`: Encoder/Decoder for all Kafka primitive types
- `protocol/request.go`: RequestHeader and ResponseHeader structs
- `protocol/api/api_keys.go`: API key constants and error codes
- `protocol/api/versions.go`: ApiVersions request/response handling
- `protocol/api/metadata.go`: Metadata request/response handling
- `network/server.go`: TCP server with accept loop
- `network/connection.go`: Per-connection goroutine with frame parsing
- `broker/handler.go`: API key router
- `cmd/broker/main.go`: Broker entry point

**Test it:**
```bash
go run cmd/broker/main.go --addr localhost:9092
```

Then connect with `kafkacat` or `kafka-console-producer.sh` — the broker will respond to ApiVersions and Metadata requests with proper Kafka protocol frames.
