package topic

import (
	"fmt"
	"hash/fnv"
	"sync"
)

// Topic represents a Kafka topic with multiple partitions
type Topic struct {
	Name            string
	NumPartitions   int32
	ReplicationFactor int32
	Partitions      []*Partition
	Config          TopicConfig
	mu              sync.RWMutex
}

// TopicConfig contains topic-level configuration
type TopicConfig struct {
	SegmentBytes   int64
	RetentionMs    int64
	RetentionBytes int64
	MinISR         int32
}

// DefaultTopicConfig returns default topic configuration
func DefaultTopicConfig() TopicConfig {
	return TopicConfig{
		SegmentBytes:   1024 * 1024 * 1024, // 1 GB
		RetentionMs:    7 * 24 * 60 * 60 * 1000, // 7 days
		RetentionBytes: -1, // Unlimited
		MinISR:         1,
	}
}

// NewTopic creates a new topic
func NewTopic(name string, numPartitions int32, replicationFactor int32, dataDir string, leaderID int32) (*Topic, error) {
	if numPartitions <= 0 {
		return nil, fmt.Errorf("number of partitions must be positive")
	}
	if replicationFactor <= 0 {
		return nil, fmt.Errorf("replication factor must be positive")
	}

	topic := &Topic{
		Name:              name,
		NumPartitions:     numPartitions,
		ReplicationFactor: replicationFactor,
		Partitions:        make([]*Partition, numPartitions),
		Config:            DefaultTopicConfig(),
	}

	// Create partitions
	for i := int32(0); i < numPartitions; i++ {
		partition, err := NewPartition(name, i, dataDir, leaderID)
		if err != nil {
			// Clean up previously created partitions
			for j := int32(0); j < i; j++ {
				topic.Partitions[j].Close()
			}
			return nil, fmt.Errorf("failed to create partition %d: %w", i, err)
		}
		topic.Partitions[i] = partition
	}

	return topic, nil
}

// GetPartition returns a partition by ID
func (t *Topic) GetPartition(partitionID int32) (*Partition, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if partitionID < 0 || partitionID >= int32(len(t.Partitions)) {
		return nil, fmt.Errorf("partition %d does not exist", partitionID)
	}

	return t.Partitions[partitionID], nil
}

// GetPartitionForKey returns the partition ID for a given key
func (t *Topic) GetPartitionForKey(key []byte) int32 {
	if key == nil || len(key) == 0 {
		// Round-robin for null keys (would need counter state)
		return 0
	}

	// Use murmur2 hash (simplified - real Kafka uses murmur2)
	// For now, use FNV hash as a substitute
	h := fnv.New32a()
	h.Write(key)
	hash := h.Sum32()

	return int32(hash) % t.NumPartitions
}

// Close closes all partitions
func (t *Topic) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	var errs []error
	for _, partition := range t.Partitions {
		if err := partition.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing topic: %v", errs)
	}
	return nil
}

// GetPartitionCount returns the number of partitions
func (t *Topic) GetPartitionCount() int32 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.NumPartitions
}
