package api

import "github.com/faizan/kafka/internal/protocol"

// ListOffsetsRequest requests earliest/latest offsets for partitions
// API Key: 2
type ListOffsetsRequest struct {
	ReplicaID      int32
	IsolationLevel int8 // v2+: 0=READ_UNCOMMITTED, 1=READ_COMMITTED
	Topics         []ListOffsetsTopicRequest
}

// ListOffsetsTopicRequest represents offsets request for one topic
type ListOffsetsTopicRequest struct {
	Name       string
	Partitions []ListOffsetsPartitionRequest
}

// ListOffsetsPartitionRequest represents offset request for one partition
type ListOffsetsPartitionRequest struct {
	PartitionIndex int32
	Timestamp      int64 // -2=earliest, -1=latest, >=0=timestamp
	MaxNumOffsets  int32 // v0 only
}

// DecodeListOffsetsRequest decodes a ListOffsets request
func DecodeListOffsetsRequest(d *protocol.Decoder, version int16) (*ListOffsetsRequest, error) {
	req := &ListOffsetsRequest{}
	var err error

	req.ReplicaID, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}

	// v2+ includes isolation level
	if version >= 2 {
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

	req.Topics = make([]ListOffsetsTopicRequest, topicCount)
	for i := int32(0); i < topicCount; i++ {
		topic := ListOffsetsTopicRequest{}

		topic.Name, err = d.ReadString()
		if err != nil {
			return nil, err
		}

		// Partitions array
		partitionCount, err := d.ReadInt32()
		if err != nil {
			return nil, err
		}

		topic.Partitions = make([]ListOffsetsPartitionRequest, partitionCount)
		for j := int32(0); j < partitionCount; j++ {
			partition := ListOffsetsPartitionRequest{}

			partition.PartitionIndex, err = d.ReadInt32()
			if err != nil {
				return nil, err
			}

			partition.Timestamp, err = d.ReadInt64()
			if err != nil {
				return nil, err
			}

			// v0 includes maxNumOffsets
			if version == 0 {
				partition.MaxNumOffsets, err = d.ReadInt32()
				if err != nil {
					return nil, err
				}
			}

			topic.Partitions[j] = partition
		}

		req.Topics[i] = topic
	}

	return req, nil
}

// ListOffsetsResponse contains offsets for requested partitions
type ListOffsetsResponse struct {
	ThrottleTimeMs int32 // v2+
	Topics         []ListOffsetsTopicResponse
}

// ListOffsetsTopicResponse represents offset response for one topic
type ListOffsetsTopicResponse struct {
	Name       string
	Partitions []ListOffsetsPartitionResponse
}

// ListOffsetsPartitionResponse represents offset response for one partition
type ListOffsetsPartitionResponse struct {
	PartitionIndex int32
	ErrorCode      ErrorCode
	Timestamp      int64   // v1+
	Offset         int64   // v1+: single offset, v0: array of offsets
	LeaderEpoch    int32   // v4+
}

// Encode encodes the ListOffsets response
func (r *ListOffsetsResponse) Encode(e *protocol.Encoder, version int16) {
	// v2+ includes throttle time
	if version >= 2 {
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

			if version == 0 {
				// v0: array of offsets (we just return one)
				e.WriteInt32(1) // Array length
				e.WriteInt64(partition.Offset)
			} else {
				// v1+: single offset + timestamp
				e.WriteInt64(partition.Timestamp)
				e.WriteInt64(partition.Offset)

				// v4+ includes leader epoch
				if version >= 4 {
					e.WriteInt32(partition.LeaderEpoch)
				}
			}
		}
	}
}
