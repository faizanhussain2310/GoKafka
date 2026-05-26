package api

import "github.com/faizan/kafka/internal/protocol"

// FetchRequest reads records from partitions
// API Key: 1
type FetchRequest struct {
	ReplicaID      int32
	MaxWaitMs      int32
	MinBytes       int32
	MaxBytes       int32 // v3+
	IsolationLevel int8  // v4+: 0=READ_UNCOMMITTED, 1=READ_COMMITTED
	Topics         []FetchTopicRequest
}

// FetchTopicRequest represents fetch request for one topic
type FetchTopicRequest struct {
	Name       string
	Partitions []FetchPartitionRequest
}

// FetchPartitionRequest represents fetch request for one partition
type FetchPartitionRequest struct {
	Partition          int32
	FetchOffset        int64
	LogStartOffset     int64 // v5+
	PartitionMaxBytes  int32
}

// DecodeFetchRequest decodes a Fetch request
func DecodeFetchRequest(d *protocol.Decoder, version int16) (*FetchRequest, error) {
	req := &FetchRequest{}
	var err error

	req.ReplicaID, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.MaxWaitMs, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.MinBytes, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}

	// v3+ includes max bytes
	if version >= 3 {
		req.MaxBytes, err = d.ReadInt32()
		if err != nil {
			return nil, err
		}
	} else {
		req.MaxBytes = 50 * 1024 * 1024 // Default 50MB
	}

	// v4+ includes isolation level
	if version >= 4 {
		req.IsolationLevel, err = d.ReadInt8()
		if err != nil {
			return nil, err
		}
	}

	// Topics array
	topicCount, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.Topics = make([]FetchTopicRequest, topicCount)
	for i := int32(0); i < topicCount; i++ {
		topic := FetchTopicRequest{}

		topic.Name, err = d.ReadString()
		if err != nil {
			return nil, err
		}

		// Partitions array
		partitionCount, err := d.ReadInt32()
		if err != nil {
			return nil, err
		}

		topic.Partitions = make([]FetchPartitionRequest, partitionCount)
		for j := int32(0); j < partitionCount; j++ {
			partition := FetchPartitionRequest{}

			partition.Partition, err = d.ReadInt32()
			if err != nil {
				return nil, err
			}

			partition.FetchOffset, err = d.ReadInt64()
			if err != nil {
				return nil, err
			}

			// v5+ includes log start offset
			if version >= 5 {
				partition.LogStartOffset, err = d.ReadInt64()
				if err != nil {
					return nil, err
				}
			}

			partition.PartitionMaxBytes, err = d.ReadInt32()
			if err != nil {
				return nil, err
			}

			topic.Partitions[j] = partition
		}

		req.Topics[i] = topic
	}

	return req, nil
}

// FetchResponse contains records from partitions
type FetchResponse struct {
	ThrottleTimeMs int32 // v1+
	Topics         []FetchTopicResponse
}

// FetchTopicResponse represents fetch response for one topic
type FetchTopicResponse struct {
	Name       string
	Partitions []FetchPartitionResponse
}

// FetchPartitionResponse represents fetch response for one partition
type FetchPartitionResponse struct {
	PartitionIndex     int32
	ErrorCode          ErrorCode
	HighWatermark      int64
	LastStableOffset   int64 // v4+
	LogStartOffset     int64 // v5+
	RecordSet          []byte
}

// Encode encodes the Fetch response
func (r *FetchResponse) Encode(e *protocol.Encoder, version int16) {
	// v1+ includes throttle time
	if version >= 1 {
		e.WriteInt32(r.ThrottleTimeMs)
	}

	// Topics array
	e.WriteInt32(int32(len(r.Topics)))
	for _, topic := range r.Topics {
		e.WriteString(topic.Name)

		// Partitions array
		e.WriteInt32(int32(len(topic.Partitions)))
		for _, partition := range topic.Partitions {
			e.WriteInt32(partition.PartitionIndex)
			e.WriteInt16(int16(partition.ErrorCode))
			e.WriteInt64(partition.HighWatermark)

			// v4+ includes last stable offset
			if version >= 4 {
				e.WriteInt64(partition.LastStableOffset)
			}

			// v5+ includes log start offset
			if version >= 5 {
				e.WriteInt64(partition.LogStartOffset)
			}

			// v4+ includes aborted transactions (empty for now)
			if version >= 4 {
				e.WriteInt32(0) // No aborted transactions
			}

			// Record set (length-prefixed)
			if len(partition.RecordSet) > 0 {
				e.WriteInt32(int32(len(partition.RecordSet)))
				e.WriteRawBytes(partition.RecordSet)
			} else {
				e.WriteInt32(0)
			}
		}
	}
}
