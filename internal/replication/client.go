// Package replication implements the follower-side replication protocol.
//
// In Kafka, replication works as a pull model: followers fetch from the leader
// exactly like a consumer would, except they set ReplicaID to their own broker ID
// instead of -1. The leader uses this to track each follower's LEO and compute HW.
//
// The key objects:
//   - KafkaClient: a minimal Kafka protocol client (TCP + framing)
//   - ReplicaFetcher: runs the fetch loop for one or more partitions
//
// To start multi-broker replication:
//  1. The controller assigns partitions and tells followers who the leader is.
//  2. Each follower creates a ReplicaFetcher pointing at the leader.
//  3. The ReplicaFetcher continuously calls Fetch on the leader.
//  4. The leader calls partition.UpdateReplicaLEO() on each fetch, advancing HW.
//
// D4 (KRaft): The controller itself needs a distributed metadata log (Raft) to
// survive restarts and leader failures. Until D4 is implemented, the controller
// is a single in-process coordinator that lives inside the broker process.
package replication

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync/atomic"
)

// KafkaClient is a minimal Kafka protocol client over a single TCP connection.
// It handles request framing (4-byte length prefix) and correlation IDs.
type KafkaClient struct {
	conn          net.Conn
	correlationID atomic.Int32
}

// Dial opens a TCP connection to a Kafka broker and returns a client.
func Dial(addr string) (*KafkaClient, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to broker %s: %w", addr, err)
	}
	return &KafkaClient{conn: conn}, nil
}

// Send writes a framed Kafka request and reads the framed response body.
// corrID is the correlation ID embedded in requestBytes; it is validated
// against the correlation ID echoed back in the response header.
func (c *KafkaClient) Send(corrID int32, requestBytes []byte) ([]byte, error) {
	// Write: 4-byte length prefix + request
	lenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(lenBuf, uint32(len(requestBytes)))

	if _, err := c.conn.Write(lenBuf); err != nil {
		return nil, fmt.Errorf("write length: %w", err)
	}
	if _, err := c.conn.Write(requestBytes); err != nil {
		return nil, fmt.Errorf("write request: %w", err)
	}

	// Read: 4-byte response length
	if _, err := io.ReadFull(c.conn, lenBuf); err != nil {
		return nil, fmt.Errorf("read response length: %w", err)
	}
	respLen := binary.BigEndian.Uint32(lenBuf)

	// Read: response body (first 4 bytes are the echoed correlation ID)
	respBody := make([]byte, respLen)
	if _, err := io.ReadFull(c.conn, respBody); err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}

	if len(respBody) < 4 {
		return nil, fmt.Errorf("response too short")
	}

	// Validate correlation ID
	gotCorrID := int32(binary.BigEndian.Uint32(respBody[:4]))
	if gotCorrID != corrID {
		return nil, fmt.Errorf("correlation ID mismatch: sent %d, got %d", corrID, gotCorrID)
	}

	return respBody[4:], nil
}

// NextCorrelationID returns a monotonically increasing correlation ID.
func (c *KafkaClient) NextCorrelationID() int32 {
	return c.correlationID.Add(1)
}

// Close closes the underlying connection.
func (c *KafkaClient) Close() error {
	return c.conn.Close()
}
