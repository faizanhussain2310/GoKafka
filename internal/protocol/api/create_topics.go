package api

import "github.com/faizan/kafka/internal/protocol"

// CreateTopicsRequest creates new topics
// API Key: 19
type CreateTopicsRequest struct {
	Topics             []CreatableTopic
	TimeoutMs          int32
	ValidateOnly       bool // v1+
}

// CreatableTopic represents a topic to be created
type CreatableTopic struct {
	Name              string
	NumPartitions     int32
	ReplicationFactor int16
	Assignments       []ReplicaAssignment // If specified, numPartitions/replicationFactor ignored
	Configs           []TopicConfig
}

// ReplicaAssignment assigns replicas to a partition
type ReplicaAssignment struct {
	PartitionIndex int32
	BrokerIDs      []int32
}

// TopicConfig represents a topic configuration
type TopicConfig struct {
	Name  string
	Value string
}

// DecodeCreateTopicsRequest decodes a CreateTopics request
func DecodeCreateTopicsRequest(d *protocol.Decoder, version int16) (*CreateTopicsRequest, error) {
	req := &CreateTopicsRequest{}
	
	// Read topics array
	topicCount, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}
	
	req.Topics = make([]CreatableTopic, topicCount)
	for i := int32(0); i < topicCount; i++ {
		topic := CreatableTopic{}
		
		topic.Name, err = d.ReadString()
		if err != nil {
			return nil, err
		}
		
		topic.NumPartitions, err = d.ReadInt32()
		if err != nil {
			return nil, err
		}
		
		repFactor, err := d.ReadInt16()
		if err != nil {
			return nil, err
		}
		topic.ReplicationFactor = repFactor
		
		// Read assignments
		assignmentCount, err := d.ReadInt32()
		if err != nil {
			return nil, err
		}
		
		if assignmentCount > 0 {
			topic.Assignments = make([]ReplicaAssignment, assignmentCount)
			for j := int32(0); j < assignmentCount; j++ {
				partitionIndex, err := d.ReadInt32()
				if err != nil {
					return nil, err
				}
				
				brokerCount, err := d.ReadInt32()
				if err != nil {
					return nil, err
				}
				
				brokers := make([]int32, brokerCount)
				for k := int32(0); k < brokerCount; k++ {
					brokers[k], err = d.ReadInt32()
					if err != nil {
						return nil, err
					}
				}
				
				topic.Assignments[j] = ReplicaAssignment{
					PartitionIndex: partitionIndex,
					BrokerIDs:      brokers,
				}
			}
		}
		
		// Read configs
		configCount, err := d.ReadInt32()
		if err != nil {
			return nil, err
		}
		
		if configCount > 0 {
			topic.Configs = make([]TopicConfig, configCount)
			for j := int32(0); j < configCount; j++ {
				topic.Configs[j].Name, err = d.ReadString()
				if err != nil {
					return nil, err
				}
				topic.Configs[j].Value, err = d.ReadString()
				if err != nil {
					return nil, err
				}
			}
		}
		
		req.Topics[i] = topic
	}
	
	req.TimeoutMs, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}
	
	// v1+ includes validateOnly
	if version >= 1 {
		flag, err := d.ReadInt8()
		if err != nil {
			return nil, err
		}
		req.ValidateOnly = flag != 0
	}
	
	return req, nil
}

// CreateTopicsResponse contains the result of topic creation
type CreateTopicsResponse struct {
	ThrottleTimeMs int32 // v2+
	Topics         []CreatableTopicResult
}

// CreatableTopicResult represents the result of creating a single topic
type CreatableTopicResult struct {
	Name             string
	ErrorCode        ErrorCode
	ErrorMessage     string
	NumPartitions    int32 // v5+
	ReplicationFactor int16 // v5+
	Configs          []TopicConfig // v5+
}

// Encode encodes the CreateTopics response
func (r *CreateTopicsResponse) Encode(e *protocol.Encoder, version int16) {
	// v2+ includes throttle time
	if version >= 2 {
		e.WriteInt32(r.ThrottleTimeMs)
	}
	
	// Topics array
	e.WriteInt32(int32(len(r.Topics)))
	for _, topic := range r.Topics {
		e.WriteString(topic.Name)
		e.WriteInt16(int16(topic.ErrorCode))
		
		// Error message (nullable)
		if topic.ErrorMessage == "" {
			e.WriteString("")
		} else {
			e.WriteString(topic.ErrorMessage)
		}
		
		// v5+ includes additional fields
		if version >= 5 {
			e.WriteInt32(topic.NumPartitions)
			e.WriteInt16(topic.ReplicationFactor)
			
			// Configs array
			e.WriteInt32(int32(len(topic.Configs)))
			for _, config := range topic.Configs {
				e.WriteString(config.Name)
				e.WriteString(config.Value)
			}
		}
	}
}
