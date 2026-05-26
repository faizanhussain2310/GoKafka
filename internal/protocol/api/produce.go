package api

import "github.com/faizan/kafka/internal/protocol"

// ProduceRequest writes records to partitions
// API Key: 0
type ProduceRequest struct {
	TransactionalID string // v3+, nullable
	Acks            int16
	TimeoutMs       int32
	TopicData       []ProduceTopicData
}

// ProduceTopicData represents data for one topic
type ProduceTopicData struct {
	Name          string
	PartitionData []ProducePartitionData
}

// ProducePartitionData represents data for one partition
type ProducePartitionData struct {
	Index   int32
	Records []byte // Raw RecordBatch bytes
}

// DecodeProduceRequest decodes a Produce request
func DecodeProduceRequest(d *protocol.Decoder, version int16) (*ProduceRequest, error) {
	req := &ProduceRequest{}
	var err error

	// v3+ includes transactional ID
	if version >= 3 {
		req.TransactionalID, err = d.ReadString()
		if err != nil {
			return nil, err
		}
	}

	req.Acks, err = d.ReadInt16()
	if err != nil {
		return nil, err
	}

	req.TimeoutMs, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}

	// Read topics array
	topicCount, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.TopicData = make([]ProduceTopicData, topicCount)
	for i := int32(0); i < topicCount; i++ {
		topic := ProduceTopicData{}

		topic.Name, err = d.ReadString()
		if err != nil {
			return nil, err
		}

		// Read partitions array
		partitionCount, err := d.ReadInt32()
		if err != nil {
			return nil, err
		}

		topic.PartitionData = make([]ProducePartitionData, partitionCount)
		for j := int32(0); j < partitionCount; j++ {
			partition := ProducePartitionData{}

			partition.Index, err = d.ReadInt32()
			if err != nil {
				return nil, err
			}

			// Read record set size and data
			recordsSize, err := d.ReadInt32()
			if err != nil {
				return nil, err
			}

			if recordsSize > 0 {
				partition.Records, err = d.ReadRawBytes(int(recordsSize))
				if err != nil {
					return nil, err
				}
			}

			topic.PartitionData[j] = partition
		}

		req.TopicData[i] = topic
	}

	return req, nil
}

// ProduceResponse contains the result of a produce request
type ProduceResponse struct {
	Responses      []ProduceTopicResponse
	ThrottleTimeMs int32 // v1+
}

// ProduceTopicResponse represents the response for one topic
type ProduceTopicResponse struct {
	Name              string
	PartitionResponses []ProducePartitionResponse
}

// ProducePartitionResponse represents the response for one partition
type ProducePartitionResponse struct {
	Index            int32
	ErrorCode        ErrorCode
	BaseOffset       int64
	LogAppendTimeMs  int64 // v2+
	LogStartOffset   int64 // v5+
}

// Encode encodes the Produce response
func (r *ProduceResponse) Encode(e *protocol.Encoder, version int16) {
	// Topics array
	e.WriteInt32(int32(len(r.Responses)))
	for _, topic := range r.Responses {
		e.WriteString(topic.Name)

		// Partitions array
		e.WriteInt32(int32(len(topic.PartitionResponses)))
		for _, partition := range topic.PartitionResponses {
			e.WriteInt32(partition.Index)
			e.WriteInt16(int16(partition.ErrorCode))
			e.WriteInt64(partition.BaseOffset)

			// v2+ includes log append time
			if version >= 2 {
				e.WriteInt64(partition.LogAppendTimeMs)
			}

			// v5+ includes log start offset
			if version >= 5 {
				e.WriteInt64(partition.LogStartOffset)
			}
		}
	}

	// v1+ includes throttle time
	if version >= 1 {
		e.WriteInt32(r.ThrottleTimeMs)
	}
}
