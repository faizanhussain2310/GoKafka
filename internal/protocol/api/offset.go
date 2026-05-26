package api

import "github.com/faizan/kafka/internal/protocol"

// OffsetCommitRequest commits offsets for a consumer group
// API Key: 8
type OffsetCommitRequest struct {
	GroupID         string
	GenerationID    int32  // v1+
	MemberID        string // v1+
	RetentionTimeMs int64  // v2-v4
	Topics          []OffsetCommitTopicRequest
}

// OffsetCommitTopicRequest represents offset commits for one topic
type OffsetCommitTopicRequest struct {
	Name       string
	Partitions []OffsetCommitPartitionRequest
}

// OffsetCommitPartitionRequest represents offset commit for one partition
type OffsetCommitPartitionRequest struct {
	PartitionIndex int32
	Offset         int64
	Metadata       string
}

// DecodeOffsetCommitRequest decodes an OffsetCommit request
func DecodeOffsetCommitRequest(d *protocol.Decoder, version int16) (*OffsetCommitRequest, error) {
	req := &OffsetCommitRequest{}
	var err error

	req.GroupID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	// v1+ includes generation ID and member ID
	if version >= 1 {
		req.GenerationID, err = d.ReadInt32()
		if err != nil {
			return nil, err
		}

		req.MemberID, err = d.ReadString()
		if err != nil {
			return nil, err
		}
	}

	// v2-v4 includes retention time
	if version >= 2 && version <= 4 {
		req.RetentionTimeMs, err = d.ReadInt64()
		if err != nil {
			return nil, err
		}
	}

	// Topics array
	topicCount, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.Topics = make([]OffsetCommitTopicRequest, topicCount)
	for i := int32(0); i < topicCount; i++ {
		topic := OffsetCommitTopicRequest{}

		topic.Name, err = d.ReadString()
		if err != nil {
			return nil, err
		}

		// Partitions array
		partitionCount, err := d.ReadInt32()
		if err != nil {
			return nil, err
		}

		topic.Partitions = make([]OffsetCommitPartitionRequest, partitionCount)
		for j := int32(0); j < partitionCount; j++ {
			partition := OffsetCommitPartitionRequest{}

			partition.PartitionIndex, err = d.ReadInt32()
			if err != nil {
				return nil, err
			}

			partition.Offset, err = d.ReadInt64()
			if err != nil {
				return nil, err
			}

			partition.Metadata, err = d.ReadString()
			if err != nil {
				return nil, err
			}

			topic.Partitions[j] = partition
		}

		req.Topics[i] = topic
	}

	return req, nil
}

// OffsetCommitResponse contains results of offset commits
type OffsetCommitResponse struct {
	Topics []OffsetCommitTopicResponse
}

// OffsetCommitTopicResponse represents commit response for one topic
type OffsetCommitTopicResponse struct {
	Name       string
	Partitions []OffsetCommitPartitionResponse
}

// OffsetCommitPartitionResponse represents commit response for one partition
type OffsetCommitPartitionResponse struct {
	PartitionIndex int32
	ErrorCode      ErrorCode
}

// Encode encodes the OffsetCommit response
func (r *OffsetCommitResponse) Encode(e *protocol.Encoder, version int16) {
	// Topics array
	e.WriteInt32(int32(len(r.Topics)))
	for _, topic := range r.Topics {
		e.WriteString(topic.Name)

		// Partitions array
		e.WriteInt32(int32(len(topic.Partitions)))
		for _, partition := range topic.Partitions {
			e.WriteInt32(partition.PartitionIndex)
			e.WriteInt16(int16(partition.ErrorCode))
		}
	}
}

// OffsetFetchRequest fetches committed offsets for a consumer group
// API Key: 9
type OffsetFetchRequest struct {
	GroupID string
	Topics  []OffsetFetchTopicRequest
}

// OffsetFetchTopicRequest represents offset fetch for one topic
type OffsetFetchTopicRequest struct {
	Name       string
	Partitions []int32
}

// DecodeOffsetFetchRequest decodes an OffsetFetch request
func DecodeOffsetFetchRequest(d *protocol.Decoder, version int16) (*OffsetFetchRequest, error) {
	req := &OffsetFetchRequest{}
	var err error

	req.GroupID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	// Topics array
	topicCount, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}

	// Null topics means fetch all
	if topicCount == -1 {
		req.Topics = nil
		return req, nil
	}

	req.Topics = make([]OffsetFetchTopicRequest, topicCount)
	for i := int32(0); i < topicCount; i++ {
		topic := OffsetFetchTopicRequest{}

		topic.Name, err = d.ReadString()
		if err != nil {
			return nil, err
		}

		// Partitions array
		partitionCount, err := d.ReadInt32()
		if err != nil {
			return nil, err
		}

		topic.Partitions = make([]int32, partitionCount)
		for j := int32(0); j < partitionCount; j++ {
			topic.Partitions[j], err = d.ReadInt32()
			if err != nil {
				return nil, err
			}
		}

		req.Topics[i] = topic
	}

	return req, nil
}

// OffsetFetchResponse contains committed offsets
type OffsetFetchResponse struct {
	Topics []OffsetFetchTopicResponse
}

// OffsetFetchTopicResponse represents offset fetch response for one topic
type OffsetFetchTopicResponse struct {
	Name       string
	Partitions []OffsetFetchPartitionResponse
}

// OffsetFetchPartitionResponse represents offset fetch response for one partition
type OffsetFetchPartitionResponse struct {
	PartitionIndex int32
	Offset         int64
	Metadata       string
	ErrorCode      ErrorCode
}

// Encode encodes the OffsetFetch response
func (r *OffsetFetchResponse) Encode(e *protocol.Encoder, version int16) {
	// Topics array
	e.WriteInt32(int32(len(r.Topics)))
	for _, topic := range r.Topics {
		e.WriteString(topic.Name)

		// Partitions array
		e.WriteInt32(int32(len(topic.Partitions)))
		for _, partition := range topic.Partitions {
			e.WriteInt32(partition.PartitionIndex)
			e.WriteInt64(partition.Offset)
			e.WriteString(partition.Metadata)
			e.WriteInt16(int16(partition.ErrorCode))
		}
	}
}

// FindCoordinatorRequest finds the coordinator for a group
// API Key: 10
type FindCoordinatorRequest struct {
	Key     string // group ID or transactional ID
	KeyType int8   // v1+: 0=group, 1=transaction
}

// DecodeFindCoordinatorRequest decodes a FindCoordinator request
func DecodeFindCoordinatorRequest(d *protocol.Decoder, version int16) (*FindCoordinatorRequest, error) {
	req := &FindCoordinatorRequest{}
	var err error

	req.Key, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	// v1+ includes key type
	if version >= 1 {
		req.KeyType, err = d.ReadInt8()
		if err != nil {
			return nil, err
		}
	}

	return req, nil
}

// FindCoordinatorResponse contains coordinator information
type FindCoordinatorResponse struct {
	ErrorCode   ErrorCode
	NodeID      int32
	Host        string
	Port        int32
}

// Encode encodes the FindCoordinator response
func (r *FindCoordinatorResponse) Encode(e *protocol.Encoder, version int16) {
	e.WriteInt16(int16(r.ErrorCode))
	e.WriteInt32(r.NodeID)
	e.WriteString(r.Host)
	e.WriteInt32(r.Port)
}
