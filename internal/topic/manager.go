package topic

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/faizan/kafka/internal/protocol/api"
)

// topicRecord is the on-disk representation of a topic.
type topicRecord struct {
	Name              string `json:"name"`
	NumPartitions     int32  `json:"partitions"`
	ReplicationFactor int32  `json:"replication_factor"`
}

// Manager manages all topics on this broker.
// Topic metadata is persisted to topics.json in the data directory so topics
// survive broker restarts without needing ZooKeeper/KRaft.
type Manager struct {
	brokerID int32
	dataDir  string
	topics   map[string]*Topic
	mu       sync.RWMutex
}

// NewManager creates a new topic manager and loads previously persisted topics.
func NewManager(brokerID int32, dataDir string) *Manager {
	m := &Manager{
		brokerID: brokerID,
		dataDir:  dataDir,
		topics:   make(map[string]*Topic),
	}
	// Best-effort: load persisted topics; log but don't crash on failure
	if err := m.loadPersistedTopics(); err != nil {
		fmt.Printf("Warning: failed to load persisted topics: %v\n", err)
	}
	return m
}

// metaPath returns the path to the topics metadata file.
func (m *Manager) metaPath() string {
	return filepath.Join(m.dataDir, "topics.json")
}

// loadPersistedTopics reads topics.json and recreates all topics.
// Partition data is loaded from disk automatically by storage.NewLog.
func (m *Manager) loadPersistedTopics() error {
	data, err := os.ReadFile(m.metaPath())
	if os.IsNotExist(err) {
		return nil // Fresh start
	}
	if err != nil {
		return err
	}

	var records []topicRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return fmt.Errorf("corrupt topics.json: %w", err)
	}

	for _, rec := range records {
		topic, err := NewTopic(rec.Name, rec.NumPartitions, rec.ReplicationFactor, m.dataDir, m.brokerID)
		if err != nil {
			fmt.Printf("Warning: failed to load topic %s: %v\n", rec.Name, err)
			continue
		}
		m.topics[rec.Name] = topic
		fmt.Printf("Loaded topic: %s (%d partitions)\n", rec.Name, rec.NumPartitions)
	}

	return nil
}

// persistTopics writes the current topic list to topics.json atomically.
// Must be called with m.mu held (write lock).
func (m *Manager) persistTopics() error {
	records := make([]topicRecord, 0, len(m.topics))
	for _, t := range m.topics {
		records = append(records, topicRecord{
			Name:              t.Name,
			NumPartitions:     t.NumPartitions,
			ReplicationFactor: t.ReplicationFactor,
		})
	}

	data, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return err
	}

	// Write atomically: temp file → rename
	tmpPath := m.metaPath() + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmpPath, m.metaPath())
}

// CreateTopic creates a new topic and persists the updated topic list.
func (m *Manager) CreateTopic(name string, numPartitions int32, replicationFactor int32) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.topics[name]; exists {
		return fmt.Errorf("topic %s already exists", name)
	}

	topic, err := NewTopic(name, numPartitions, replicationFactor, m.dataDir, m.brokerID)
	if err != nil {
		return fmt.Errorf("failed to create topic: %w", err)
	}

	m.topics[name] = topic

	if err := m.persistTopics(); err != nil {
		// Roll back in-memory state if we can't persist
		delete(m.topics, name)
		topic.Close()
		return fmt.Errorf("failed to persist topic metadata: %w", err)
	}

	return nil
}

// DeleteTopic deletes a topic and persists the updated topic list.
func (m *Manager) DeleteTopic(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	topic, exists := m.topics[name]
	if !exists {
		return fmt.Errorf("topic %s does not exist", name)
	}

	if err := topic.Close(); err != nil {
		return fmt.Errorf("failed to close topic: %w", err)
	}

	delete(m.topics, name)

	// Remove all partition data directories from disk so storage space is freed
	// and the topic doesn't reappear after a restart.
	for i := int32(0); i < topic.NumPartitions; i++ {
		dir := filepath.Join(m.dataDir, fmt.Sprintf("%s-%d", name, i))
		if err := os.RemoveAll(dir); err != nil {
			fmt.Printf("Warning: failed to remove partition dir %s: %v\n", dir, err)
		}
	}

	if err := m.persistTopics(); err != nil {
		return fmt.Errorf("topic deleted from memory but metadata persist failed: %w", err)
	}

	return nil
}

// GetTopic returns a topic by name.
func (m *Manager) GetTopic(name string) (*Topic, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	topic, exists := m.topics[name]
	if !exists {
		return nil, fmt.Errorf("topic %s does not exist", name)
	}

	return topic, nil
}

// GetAllTopics returns all topics.
func (m *Manager) GetAllTopics() []*Topic {
	m.mu.RLock()
	defer m.mu.RUnlock()

	topics := make([]*Topic, 0, len(m.topics))
	for _, topic := range m.topics {
		topics = append(topics, topic)
	}
	return topics
}

// TopicExists checks if a topic exists.
func (m *Manager) TopicExists(name string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, exists := m.topics[name]
	return exists
}

// GetMetadata returns metadata for specified topics.
func (m *Manager) GetMetadata(topicNames []string) []api.TopicMetadata {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var metadata []api.TopicMetadata

	if topicNames == nil {
		for _, topic := range m.topics {
			metadata = append(metadata, m.buildTopicMetadata(topic))
		}
	} else {
		for _, name := range topicNames {
			topic, exists := m.topics[name]
			if !exists {
				metadata = append(metadata, api.TopicMetadata{
					ErrorCode:  api.UnknownTopicOrPartition,
					TopicName:  name,
					IsInternal: false,
					Partitions: []api.PartitionMetadata{},
				})
			} else {
				metadata = append(metadata, m.buildTopicMetadata(topic))
			}
		}
	}

	return metadata
}

func (m *Manager) buildTopicMetadata(topic *Topic) api.TopicMetadata {
	partitions := make([]api.PartitionMetadata, len(topic.Partitions))

	for i, partition := range topic.Partitions {
		partitions[i] = api.PartitionMetadata{
			ErrorCode:       api.None,
			PartitionIndex:  int32(i),
			LeaderID:        partition.GetLeader(),
			LeaderEpoch:     partition.GetLeaderEpoch(),
			ReplicaNodes:    partition.GetReplicas(),
			IsrNodes:        partition.GetISR(),
			OfflineReplicas: []int32{},
		}
	}

	return api.TopicMetadata{
		ErrorCode:  api.None,
		TopicName:  topic.Name,
		IsInternal: isInternalTopic(topic.Name),
		Partitions: partitions,
	}
}

func isInternalTopic(name string) bool {
	return name == "__consumer_offsets" || name == "__transaction_state" || name == "__cluster_metadata"
}

// ForEachPartition calls fn for every partition across all topics.
// Holds a read lock for the duration — fn must not call back into Manager.
func (m *Manager) ForEachPartition(fn func(topicName string, p *Partition)) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for name, t := range m.topics {
		for _, p := range t.Partitions {
			fn(name, p)
		}
	}
}

// Close closes all topics.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var errs []error
	for _, topic := range m.topics {
		if err := topic.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing topics: %v", errs)
	}
	return nil
}
