package api

import "github.com/faizan/kafka/internal/protocol"

// MetadataRequest asks for cluster and topic metadata
// API Key: 3
type MetadataRequest struct {
	Topics                 []string // null = all topics
	AllowAutoTopicCreation bool     // v4+
}

// DecodeMetadataRequest decodes a Metadata request
func DecodeMetadataRequest(d *protocol.Decoder, version int16) (*MetadataRequest, error) {
	req := &MetadataRequest{}
	
	// Read array of topics
	arrayLen, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}
	
	if arrayLen == -1 {
		// null = request all topics
		req.Topics = nil
	} else {
		req.Topics = make([]string, arrayLen)
		for i := int32(0); i < arrayLen; i++ {
			topic, err := d.ReadString()
			if err != nil {
				return nil, err
			}
			req.Topics[i] = topic
		}
	}
	
	// v4+ includes allow_auto_topic_creation
	if version >= 4 {
		flag, err := d.ReadInt8()
		if err != nil {
			return nil, err
		}
		req.AllowAutoTopicCreation = flag != 0
	}
	
	return req, nil
}

// MetadataResponse contains cluster and topic metadata
type MetadataResponse struct {
	ThrottleTimeMs int32 // v3+
	Brokers        []Broker
	ClusterID      string // v2+, nullable
	ControllerID   int32  // v1+
	Topics         []TopicMetadata
}

// Broker represents a broker in the cluster
type Broker struct {
	NodeID int32
	Host   string
	Port   int32
	Rack   string // v1+, nullable
}

// TopicMetadata represents metadata for a single topic
type TopicMetadata struct {
	ErrorCode        ErrorCode
	TopicName        string
	IsInternal       bool // v1+
	Partitions       []PartitionMetadata
	TopicAuthorizedOperations int32 // v8+
}

// PartitionMetadata represents metadata for a single partition
type PartitionMetadata struct {
	ErrorCode       ErrorCode
	PartitionIndex  int32
	LeaderID        int32
	LeaderEpoch     int32 // v7+
	ReplicaNodes    []int32
	IsrNodes        []int32
	OfflineReplicas []int32 // v5+
}

// Encode encodes the Metadata response
func (r *MetadataResponse) Encode(e *protocol.Encoder, version int16) {
	// v3+ includes throttle time
	if version >= 3 {
		e.WriteInt32(r.ThrottleTimeMs)
	}
	
	// Brokers array
	e.WriteInt32(int32(len(r.Brokers)))
	for _, broker := range r.Brokers {
		e.WriteInt32(broker.NodeID)
		e.WriteString(broker.Host)
		e.WriteInt32(broker.Port)
		if version >= 1 {
			e.WriteString(broker.Rack)
		}
	}
	
	// v2+ includes cluster ID
	if version >= 2 {
		e.WriteString(r.ClusterID)
	}
	
	// v1+ includes controller ID
	if version >= 1 {
		e.WriteInt32(r.ControllerID)
	}
	
	// Topics array
	e.WriteInt32(int32(len(r.Topics)))
	for _, topic := range r.Topics {
		e.WriteInt16(int16(topic.ErrorCode))
		e.WriteString(topic.TopicName)
		if version >= 1 {
			e.WriteInt8(boolToByte(topic.IsInternal))
		}
		
		// Partitions array
		e.WriteInt32(int32(len(topic.Partitions)))
		for _, partition := range topic.Partitions {
			e.WriteInt16(int16(partition.ErrorCode))
			e.WriteInt32(partition.PartitionIndex)
			e.WriteInt32(partition.LeaderID)
			if version >= 7 {
				e.WriteInt32(partition.LeaderEpoch)
			}
			
			// Replica nodes
			e.WriteInt32(int32(len(partition.ReplicaNodes)))
			for _, nodeID := range partition.ReplicaNodes {
				e.WriteInt32(nodeID)
			}
			
			// ISR nodes
			e.WriteInt32(int32(len(partition.IsrNodes)))
			for _, nodeID := range partition.IsrNodes {
				e.WriteInt32(nodeID)
			}
			
			// v5+ includes offline replicas
			if version >= 5 {
				e.WriteInt32(int32(len(partition.OfflineReplicas)))
				for _, nodeID := range partition.OfflineReplicas {
					e.WriteInt32(nodeID)
				}
			}
		}
		
		// v8+ includes topic authorized operations
		if version >= 8 {
			e.WriteInt32(topic.TopicAuthorizedOperations)
		}
	}
}

func boolToByte(b bool) int8 {
	if b {
		return 1
	}
	return 0
}
