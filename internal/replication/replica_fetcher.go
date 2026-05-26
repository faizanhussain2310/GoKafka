package replication

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/faizan/kafka/internal/storage"
	"github.com/faizan/kafka/internal/topic"
)

// topicPartition is a (topic, partition) tuple used as a map key.
type topicPartition struct {
	Topic     string
	Partition int32
}

// PartitionState holds the local state for one partition being replicated.
type PartitionState struct {
	Partition   *topic.Partition
	FetchOffset int64 // next offset to fetch from leader (== our LEO)
}

// ReplicaFetcher runs the follower replication loop.
//
// It continuously issues Fetch requests to the leader broker and appends
// received record batches to the local partition logs. After each fetch it
// reports its LEO back to the leader (embedded in the Fetch request's
// ReplicaID field — the leader recognises non-(-1) replica IDs and updates
// its tracking accordingly).
//
// One ReplicaFetcher handles all partitions whose leader lives on the same
// broker (real Kafka does the same — one fetcher thread per leader broker).
type ReplicaFetcher struct {
	replicaID   int32
	leaderAddr  string
	partitions  map[topicPartition]*PartitionState
	fetchWaitMs int32 // maxWaitMs sent in every Fetch request
	fetchMinB   int32 // minBytes sent in every Fetch request
	client      *KafkaClient // persistent TCP connection to the leader
}

// NewReplicaFetcher creates a fetcher for the given leader broker.
func NewReplicaFetcher(replicaID int32, leaderAddr string) *ReplicaFetcher {
	return &ReplicaFetcher{
		replicaID:   replicaID,
		leaderAddr:  leaderAddr,
		partitions:  make(map[topicPartition]*PartitionState),
		fetchWaitMs: 500,   // wait up to 500ms for data
		fetchMinB:   1,     // return as soon as there's at least 1 byte
	}
}

// AddPartition registers a partition to replicate from the leader.
func (rf *ReplicaFetcher) AddPartition(topicName string, partitionID int32, p *topic.Partition) {
	key := topicPartition{Topic: topicName, Partition: partitionID}
	rf.partitions[key] = &PartitionState{
		Partition:   p,
		FetchOffset: p.LogEndOffset(), // Start from where we currently are
	}
}

// Start runs the fetch loop until ctx is cancelled.
// A single persistent TCP connection is reused across all Fetch requests;
// on any send/receive error the connection is closed and re-dialled.
// This should be called in a goroutine.
func (rf *ReplicaFetcher) Start(ctx context.Context) {
	defer func() {
		if rf.client != nil {
			rf.client.Close()
			rf.client = nil
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// (Re-)connect if we don't have a live connection.
		if rf.client == nil {
			client, err := Dial(rf.leaderAddr)
			if err != nil {
				fmt.Printf("ReplicaFetcher (replica=%d → %s): connect error: %v — retrying in 1s\n",
					rf.replicaID, rf.leaderAddr, err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
				continue
			}
			rf.client = client
		}

		if err := rf.fetchOnce(); err != nil {
			fmt.Printf("ReplicaFetcher (replica=%d → %s): fetch error: %v — reconnecting\n",
				rf.replicaID, rf.leaderAddr, err)
			rf.client.Close()
			rf.client = nil
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

// fetchOnce performs a single Fetch request to the leader and appends any
// returned records to the local partition logs. Uses rf.client (persistent conn).
func (rf *ReplicaFetcher) fetchOnce() error {
	corrID := rf.client.NextCorrelationID()
	req := rf.buildFetchRequest(corrID)

	respBytes, err := rf.client.Send(corrID, req)
	if err != nil {
		return fmt.Errorf("send fetch: %w", err)
	}

	return rf.processFetchResponse(respBytes)
}

// buildFetchRequest encodes a minimal Fetch request (API key 1, version 1).
// The ReplicaID is set to our broker ID so the leader recognises this as a
// replica fetch and updates LEO tracking.
func (rf *ReplicaFetcher) buildFetchRequest(correlationID int32) []byte {
	// Request header: apiKey(2) + apiVersion(2) + correlationId(4) + clientId(2+len)
	// Fetch body: replicaId(4) + maxWaitMs(4) + minBytes(4) + topics...
	clientID := "replica-fetcher"

	buf := make([]byte, 0, 256)

	// Header
	buf = appendInt16(buf, 1)                        // API key: Fetch
	buf = appendInt16(buf, 1)                        // API version: 1
	buf = appendInt32(buf, correlationID)            //
	buf = appendString(buf, clientID)               //

	// Fetch body
	buf = appendInt32(buf, rf.replicaID)             // replicaId (our broker ID)
	buf = appendInt32(buf, rf.fetchWaitMs)           // maxWaitMs
	buf = appendInt32(buf, rf.fetchMinB)             // minBytes

	// Topics array
	// Group partitions by topic
	topicMap := make(map[string][]topicPartition)
	for key := range rf.partitions {
		topicMap[key.Topic] = append(topicMap[key.Topic], key)
	}

	buf = appendInt32(buf, int32(len(topicMap)))
	for topicName, partKeys := range topicMap {
		buf = appendString(buf, topicName)
		buf = appendInt32(buf, int32(len(partKeys)))
		for _, key := range partKeys {
			state := rf.partitions[key]
			buf = appendInt32(buf, key.Partition)         // partitionIndex
			buf = appendInt64(buf, state.FetchOffset)     // fetchOffset (our LEO)
			buf = appendInt32(buf, 1024*1024)             // partitionMaxBytes: 1MB
		}
	}

	return buf
}

// processFetchResponse parses the Fetch response and appends records to local logs.
// This is a simplified decoder for Fetch v1 responses.
func (rf *ReplicaFetcher) processFetchResponse(data []byte) error {
	if len(data) < 8 {
		return fmt.Errorf("response too short")
	}

	pos := 0

	// ThrottleTimeMs (v1+)
	pos += 4

	// Topics count
	topicCount := int(binary.BigEndian.Uint32(data[pos:]))
	pos += 4

	for i := 0; i < topicCount; i++ {
		// Topic name
		nameLen := int(binary.BigEndian.Uint16(data[pos:]))
		pos += 2
		topicName := string(data[pos : pos+nameLen])
		pos += nameLen

		// Partitions count
		partCount := int(binary.BigEndian.Uint32(data[pos:]))
		pos += 4

		for j := 0; j < partCount; j++ {
			partID := int32(binary.BigEndian.Uint32(data[pos:]))
			pos += 4
			errorCode := binary.BigEndian.Uint16(data[pos:])
			pos += 2
			_ = binary.BigEndian.Uint64(data[pos:]) // highWatermark
			pos += 8
			// v1+ lastStableOffset
			pos += 8

			// RecordSet length
			recordSetLen := int(binary.BigEndian.Uint32(data[pos:]))
			pos += 4

			if errorCode != 0 || recordSetLen <= 0 {
				pos += recordSetLen
				continue
			}

			// Decode and append records
			key := topicPartition{Topic: topicName, Partition: partID}
			state, ok := rf.partitions[key]
			if !ok || pos+recordSetLen > len(data) {
				pos += recordSetLen
				continue
			}

			recordBytes := data[pos : pos+recordSetLen]
			pos += recordSetLen

			// Decode ALL batches in the record set.  Each batch is laid out as:
			//   baseOffset[8] + batchLength[4] + <batchLength more bytes>
			// so the total size of one batch on the wire is 12 + batchLength.
			batchPos := 0
			for batchPos < len(recordBytes) {
				remaining := recordBytes[batchPos:]
				if len(remaining) < 12 {
					break
				}
				batchLen := int(binary.BigEndian.Uint32(remaining[8:12]))
				totalSize := 12 + batchLen
				if batchPos+totalSize > len(recordBytes) {
					break // incomplete batch — shouldn't happen with a well-behaved leader
				}

				batch, err := storage.DecodeRecordBatch(remaining[:totalSize])
				if err != nil {
					fmt.Printf("ReplicaFetcher: decode error for %s-%d at batchPos=%d: %v\n",
						topicName, partID, batchPos, err)
					break
				}
				batchPos += totalSize

				if _, err := state.Partition.Append(batch); err != nil {
					fmt.Printf("ReplicaFetcher: append error for %s-%d: %v\n",
						topicName, partID, err)
					break
				}

				// Advance LEO after each successfully appended batch
				state.FetchOffset = state.Partition.LogEndOffset()
				state.Partition.UpdateReplicaLEO(rf.replicaID, state.FetchOffset)

				fmt.Printf("ReplicaFetcher: replicated %d records to %s-%d (LEO=%d)\n",
					len(batch.Records), topicName, partID, state.FetchOffset)
			}
		}
	}

	return nil
}

// Helper encoding functions

func appendInt16(b []byte, v int16) []byte {
	return append(b, byte(v>>8), byte(v))
}

func appendInt32(b []byte, v int32) []byte {
	return append(b, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

func appendInt64(b []byte, v int64) []byte {
	return append(b,
		byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

func appendString(b []byte, s string) []byte {
	b = appendInt16(b, int16(len(s)))
	return append(b, s...)
}
