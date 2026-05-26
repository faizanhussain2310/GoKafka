// e2e.go — wire-protocol end-to-end test for the Kafka broker.
//
// Tests 9 core APIs using only Go stdlib (no official Kafka tools required).
// Exits 0 on success, 1 on any failure.
//
// Usage:
//   go run scripts/e2e.go
//   go run scripts/e2e.go --broker localhost:9092
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"time"
)

var broker = flag.String("broker", "localhost:9092", "Broker address to test against")

// --- helpers ---

func dial() net.Conn {
	conn, err := net.DialTimeout("tcp", *broker, 3*time.Second)
	if err != nil {
		fatalf("cannot connect to %s: %v", *broker, err)
	}
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	return conn
}

func sendRecv(conn net.Conn, apiKey, apiVersion uint16, corrID uint32, body []byte) []byte {
	clientID := "e2e"
	hdrSize := 2 + 2 + 4 + 2 + len(clientID)
	total := hdrSize + len(body)

	buf := make([]byte, 4+total)
	binary.BigEndian.PutUint32(buf[0:4], uint32(total))
	binary.BigEndian.PutUint16(buf[4:6], apiKey)
	binary.BigEndian.PutUint16(buf[6:8], apiVersion)
	binary.BigEndian.PutUint32(buf[8:12], corrID)
	binary.BigEndian.PutUint16(buf[12:14], uint16(len(clientID)))
	copy(buf[14:14+len(clientID)], clientID)
	copy(buf[14+len(clientID):], body)

	if _, err := conn.Write(buf); err != nil {
		fatalf("write (apiKey=%d): %v", apiKey, err)
	}

	var respLen int32
	if err := binary.Read(conn, binary.BigEndian, &respLen); err != nil {
		fatalf("read resp len (apiKey=%d): %v", apiKey, err)
	}
	resp := make([]byte, respLen)
	if _, err := io.ReadFull(conn, resp); err != nil {
		fatalf("read resp body (apiKey=%d): %v", apiKey, err)
	}
	corrGot := binary.BigEndian.Uint32(resp[0:4])
	if corrGot != corrID {
		fatalf("apiKey=%d: correlationID echo mismatch: got %d want %d", apiKey, corrGot, corrID)
	}
	return resp
}

func pass(name string) { fmt.Printf("  PASS  %s\n", name) }
func fail(name, reason string) {
	fmt.Printf("  FAIL  %s — %s\n", name, reason)
	os.Exit(1)
}
func fatalf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "FATAL: "+format+"\n", args...)
	os.Exit(1)
}

// --- RecordBatch builder ---

func buildBatch(value []byte) []byte {
	now := time.Now().UnixMilli()

	// Encode record: attributes(1) + tsDelta(varint=0) + offDelta(varint=0) +
	//                keyLen(varint=-1=null) + valueLen(varint) + value + headers(varint=0)
	rec := []byte{0, 0, 0, 1} // attrs=0, tsDelta=0, offDelta=0, keyLen=-1 (zigzag(1)=0x01)
	// valueLen as zigzag varint
	vl := len(value)
	zz := uint32((vl << 1) ^ (vl >> 31))
	if zz < 128 {
		rec = append(rec, byte(zz))
	} else {
		rec = append(rec, byte(zz|0x80), byte(zz>>7))
	}
	rec = append(rec, value...)
	rec = append(rec, 0) // 0 headers

	// Prefix record with its own zigzag varint length
	rl := len(rec)
	zl := uint32((rl << 1) ^ (rl >> 31))
	var recWithLen []byte
	if zl < 128 {
		recWithLen = append([]byte{byte(zl)}, rec...)
	} else {
		recWithLen = append([]byte{byte(zl | 0x80), byte(zl >> 7)}, rec...)
	}

	// Batch: baseOffset(8) + batchLen(4) + [PLE(4) + magic(1) + crc(4) + attrs(2) +
	//         lastOffDelta(4) + baseTs(8) + maxTs(8) + pid(8) + pe(2) + bseq(4) + cnt(4) + records]
	innerSize := 4 + 1 + 4 + 2 + 4 + 8 + 8 + 8 + 2 + 4 + 4 + len(recWithLen)
	batch := make([]byte, 12+innerSize)

	binary.BigEndian.PutUint64(batch[0:8], 0)            // baseOffset
	binary.BigEndian.PutUint32(batch[8:12], uint32(innerSize)) // batchLength
	binary.BigEndian.PutUint32(batch[12:16], 0)          // PLE
	batch[16] = 2                                          // magic
	// crc at [17:21] — filled below
	binary.BigEndian.PutUint16(batch[21:23], 0)          // attributes
	binary.BigEndian.PutUint32(batch[23:27], 0)          // lastOffsetDelta
	binary.BigEndian.PutUint64(batch[27:35], uint64(now)) // baseTimestamp
	binary.BigEndian.PutUint64(batch[35:43], uint64(now)) // maxTimestamp
	binary.BigEndian.PutUint64(batch[43:51], 0xFFFFFFFFFFFFFFFF) // producerId=-1
	binary.BigEndian.PutUint16(batch[51:53], 0xFFFF)     // producerEpoch=-1
	binary.BigEndian.PutUint32(batch[53:57], 0xFFFFFFFF) // baseSequence=-1
	binary.BigEndian.PutUint32(batch[57:61], 1)          // recordCount=1
	copy(batch[61:], recWithLen)

	// CRC32C over attributes..end (data[21:])
	crcVal := crc32.Checksum(batch[21:], crc32.MakeTable(crc32.Castagnoli))
	binary.BigEndian.PutUint32(batch[17:21], crcVal)

	return batch
}

// --- string/int helpers for building request bodies ---

func putString(b []byte, s string) []byte {
	b = append(b, byte(len(s)>>8), byte(len(s)))
	return append(b, s...)
}

func putInt32(b []byte, v int32) []byte {
	return append(b, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

func putInt16(b []byte, v int16) []byte {
	return append(b, byte(v>>8), byte(v))
}

func putInt64(b []byte, v int64) []byte {
	return append(b, byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

// --- tests ---

const testTopic = "e2e-test-topic"

func testApiVersions() {
	conn := dial()
	defer conn.Close()
	resp := sendRecv(conn, 18, 0, 1, nil)
	// resp[4:6] = error code, resp[6:10] = numAPIs
	if binary.BigEndian.Uint16(resp[4:6]) != 0 {
		fail("ApiVersions", "error code != 0")
	}
	numAPIs := binary.BigEndian.Uint32(resp[6:10])
	if numAPIs < 10 {
		fail("ApiVersions", fmt.Sprintf("only %d APIs returned", numAPIs))
	}
	pass(fmt.Sprintf("ApiVersions (%d APIs advertised)", numAPIs))
}

func testCreateTopics() {
	conn := dial()
	defer conn.Close()

	body := putInt32(nil, 1) // 1 topic
	body = putString(body, testTopic)
	body = putInt32(body, 2)  // numPartitions=2
	body = putInt16(body, 1)  // replicationFactor=1
	body = putInt32(body, 0)  // 0 assignments
	body = putInt32(body, 0)  // 0 configs
	body = putInt32(body, 5000) // timeout

	resp := sendRecv(conn, 19, 0, 2, body)
	// v0 response: corrID(4) + numTopics(4) + [name(2+N) + errorCode(2)]
	off := 4 + 4 // skip corrID and numTopics
	nameLen := int(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2 + nameLen
	errCode := binary.BigEndian.Uint16(resp[off : off+2])
	if errCode != 0 && errCode != 36 { // 36 = TopicAlreadyExists (ok for re-runs)
		fail("CreateTopics", fmt.Sprintf("error code %d", errCode))
	}
	pass("CreateTopics")
}

func testMetadata() {
	conn := dial()
	defer conn.Close()

	body := putInt32(nil, 1) // 1 topic filter
	body = putString(body, testTopic)

	resp := sendRecv(conn, 3, 0, 3, body)
	// v0: corrID(4) + numBrokers(4) + [...] + numTopics(4) + ...
	if len(resp) < 20 {
		fail("Metadata", "response too short")
	}
	pass(fmt.Sprintf("Metadata (%d bytes)", len(resp)))
}

func testProduce() (baseOffset int64) {
	conn := dial()
	defer conn.Close()

	batch := buildBatch([]byte("hello from e2e test"))
	batchLen := len(batch)

	body := putInt16(nil, -1)   // transactional_id = null
	body = putInt16(body, -1)   // acks = -1 (all)
	body = putInt32(body, 5000) // timeout
	body = putInt32(body, 1)    // 1 topic
	body = putString(body, testTopic)
	body = putInt32(body, 1)    // 1 partition
	body = putInt32(body, 0)    // partition 0
	body = putInt32(body, int32(batchLen))
	body = append(body, batch...)

	resp := sendRecv(conn, 0, 3, 4, body)
	// v3 response layout (broker encodes topics array first, throttle last):
	//   corrID(4) + numTopics(4) + [name(2+N) + numParts(4) +
	//     [partition(4) + errCode(2) + baseOffset(8) + logAppendTime(8)]] + throttle(4)
	off := 4 + 4 // skip corrID + numTopics
	nameLen := int(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2 + nameLen + 4 + 4 // name + numParts + partition
	errCode := binary.BigEndian.Uint16(resp[off : off+2])
	if errCode != 0 {
		fail("Produce", fmt.Sprintf("error code %d", errCode))
	}
	off += 2
	baseOffset = int64(binary.BigEndian.Uint64(resp[off : off+8]))
	pass(fmt.Sprintf("Produce (baseOffset=%d)", baseOffset))
	return baseOffset
}

func testListOffsets() {
	conn := dial()
	defer conn.Close()

	body := putInt32(nil, -1) // replicaId=-1 (consumer)
	body = putInt32(body, 1)  // 1 topic
	body = putString(body, testTopic)
	body = putInt32(body, 1)  // 1 partition
	body = putInt32(body, 0)  // partition 0
	body = putInt64(body, -1) // timestamp=-1 (latest)
	body = putInt32(body, 1)  // maxNumOffsets=1

	resp := sendRecv(conn, 2, 0, 5, body)
	if len(resp) < 30 {
		fail("ListOffsets", "response too short")
	}
	pass(fmt.Sprintf("ListOffsets (%d bytes)", len(resp)))
}

func testFetch() {
	conn := dial()
	defer conn.Close()

	body := putInt32(nil, -1)    // replicaId=-1
	body = putInt32(body, 500)   // maxWaitMs
	body = putInt32(body, 1)     // minBytes=1
	body = putInt32(body, 1<<20) // maxBytes=1MB
	body = append(body, 0)       // isolationLevel=0
	body = putInt32(body, 1)     // 1 topic
	body = putString(body, testTopic)
	body = putInt32(body, 1)     // 1 partition
	body = putInt32(body, 0)     // partition 0
	body = putInt64(body, 0)     // fetchOffset=0
	body = putInt64(body, 0)     // logStartOffset=0
	body = putInt32(body, 1<<20) // partitionMaxBytes=1MB

	resp := sendRecv(conn, 1, 4, 6, body)
	if len(resp) < 50 {
		fail("Fetch", "response too short — message may not have been stored")
	}
	pass(fmt.Sprintf("Fetch (%d bytes returned)", len(resp)))
}

func testFindCoordinator() {
	conn := dial()
	defer conn.Close()

	body := putString(nil, "test-group")
	resp := sendRecv(conn, 10, 0, 7, body)
	// v0: corrID(4) + errCode(2) + nodeId(4) + host(2+N) + port(4)
	errCode := binary.BigEndian.Uint16(resp[4:6])
	if errCode != 0 {
		fail("FindCoordinator", fmt.Sprintf("error code %d", errCode))
	}
	pass("FindCoordinator")
}

func testOffsetCommitAndFetch() {
	group := "e2e-group"

	// OffsetCommit v1: groupId + generationId(4) + memberId + topics
	// (No retentionTime field in v1 — that's v2+)
	conn := dial()
	defer conn.Close()

	body := putString(nil, group)
	body = putInt32(body, 1)    // generationId=1
	body = putString(body, "")  // memberId=""
	body = putInt32(body, 1)    // 1 topic
	body = putString(body, testTopic)
	body = putInt32(body, 1)    // 1 partition
	body = putInt32(body, 0)    // partition 0
	body = putInt64(body, 5)    // offset=5
	body = putString(body, "")  // metadata=""

	resp := sendRecv(conn, 8, 1, 8, body)
	// v1 response: corrID(4) + numTopics(4) + [name(2+N) + numParts(4) + [partition(4) + errCode(2)]]
	off := 4 + 4 // corrID + numTopics
	nameLen := int(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2 + nameLen + 4 + 4 // name + numParts + partition
	errCode := binary.BigEndian.Uint16(resp[off : off+2])
	if errCode != 0 {
		fail("OffsetCommit", fmt.Sprintf("error code %d", errCode))
	}
	pass("OffsetCommit (offset=5)")

	// OffsetFetch v1: groupId + topics
	conn2 := dial()
	defer conn2.Close()

	fetchBody := putString(nil, group)
	fetchBody = putInt32(fetchBody, 1)  // 1 topic
	fetchBody = putString(fetchBody, testTopic)
	fetchBody = putInt32(fetchBody, 1)  // 1 partition
	fetchBody = putInt32(fetchBody, 0)  // partition 0

	resp2 := sendRecv(conn2, 9, 1, 9, fetchBody)
	// v1 response: corrID(4) + numTopics(4) + [name(2+N) + numParts(4) +
	//   [partition(4) + offset(8) + metadata(2+N) + errCode(2)]]
	off2 := 4 + 4 // corrID + numTopics
	nameLen2 := int(binary.BigEndian.Uint16(resp2[off2 : off2+2]))
	off2 += 2 + nameLen2 + 4 + 4 // name + numParts + partition
	committedOffset := int64(binary.BigEndian.Uint64(resp2[off2 : off2+8]))
	if committedOffset != 5 {
		fail("OffsetFetch", fmt.Sprintf("expected offset 5, got %d", committedOffset))
	}
	pass(fmt.Sprintf("OffsetFetch (committed offset=%d)", committedOffset))
}

// --- main ---

func main() {
	flag.Parse()

	// Wait for broker to be ready (up to 10 seconds)
	fmt.Printf("Connecting to broker at %s ...\n", *broker)
	ready := false
	for i := 0; i < 20; i++ {
		conn, err := net.DialTimeout("tcp", *broker, 500*time.Millisecond)
		if err == nil {
			conn.Close()
			ready = true
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !ready {
		fatalf("broker not reachable at %s after 10s", *broker)
	}
	fmt.Println("Broker reachable. Running tests...\n")

	start := time.Now()

	testApiVersions()
	testCreateTopics()
	testMetadata()
	testProduce()
	testListOffsets()
	testFetch()
	testFindCoordinator()
	testOffsetCommitAndFetch()

	fmt.Printf("\nAll tests passed in %s\n", time.Since(start).Round(time.Millisecond))
}
