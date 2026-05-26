package raft

// MetadataStore is the interface the controller uses to read and write
// cluster state. It is the boundary between the controller logic and
// the underlying consensus mechanism (in-memory today, Raft in D4).
//
// All writes should be idempotent — the same record applied twice must
// produce the same final state. This is required by Raft's at-least-once
// delivery guarantee.
type MetadataStore interface {
	// Apply writes a metadata record to the log and updates in-memory state.
	// In D4 this goes through the Raft leader — only the active controller
	// may call Apply.
	Apply(record MetadataRecord) error

	// GetBroker returns registration info for a broker.
	GetBroker(brokerID int32) (*BrokerRegistrationRecord, bool)

	// ListBrokers returns all known (alive) brokers.
	ListBrokers() []*BrokerRegistrationRecord

	// GetPartition returns the current assignment for a partition.
	GetPartition(topicName string, partitionID int32) (*PartitionRecord, bool)

	// LastOffset returns the offset of the last committed log entry.
	// Brokers use this to know how far behind they are.
	LastOffset() int64
}

// MemoryMetadataStore is a non-replicated in-memory MetadataStore.
// It provides the current single-broker behaviour. When D4 is implemented,
// this is replaced by a Raft-backed store and deleted.
type MemoryMetadataStore struct {
	brokers    map[int32]*BrokerRegistrationRecord
	partitions map[partitionKey]*PartitionRecord
	offset     int64
}

type partitionKey struct {
	Topic       string
	PartitionID int32
}

// NewMemoryMetadataStore creates an empty in-memory store.
func NewMemoryMetadataStore() *MemoryMetadataStore {
	return &MemoryMetadataStore{
		brokers:    make(map[int32]*BrokerRegistrationRecord),
		partitions: make(map[partitionKey]*PartitionRecord),
	}
}

func (s *MemoryMetadataStore) Apply(record MetadataRecord) error {
	s.offset++
	switch record.Type {
	case RecordTypeBrokerRegistration:
		s.brokers[record.BrokerRegistration.BrokerID] = record.BrokerRegistration
	case RecordTypeBrokerFence:
		delete(s.brokers, record.BrokerFence.BrokerID)
	case RecordTypePartitionRecord:
		key := partitionKey{Topic: record.Partition.TopicID, PartitionID: record.Partition.PartitionID}
		s.partitions[key] = record.Partition
	case RecordTypeISRChange:
		key := partitionKey{Topic: record.ISRChange.TopicID, PartitionID: record.ISRChange.PartitionID}
		if p, ok := s.partitions[key]; ok {
			p.ISR = record.ISRChange.NewISR
		}
	case RecordTypeLeaderChange:
		key := partitionKey{Topic: record.LeaderChange.TopicID, PartitionID: record.LeaderChange.PartitionID}
		if p, ok := s.partitions[key]; ok {
			p.LeaderID = record.LeaderChange.NewLeaderID
			p.LeaderEpoch = record.LeaderChange.LeaderEpoch
		}
	case RecordTypeRemoveTopic:
		for k := range s.partitions {
			if k.Topic == record.RemoveTopic.TopicID {
				delete(s.partitions, k)
			}
		}
	}
	return nil
}

func (s *MemoryMetadataStore) GetBroker(brokerID int32) (*BrokerRegistrationRecord, bool) {
	b, ok := s.brokers[brokerID]
	return b, ok
}

func (s *MemoryMetadataStore) ListBrokers() []*BrokerRegistrationRecord {
	out := make([]*BrokerRegistrationRecord, 0, len(s.brokers))
	for _, b := range s.brokers {
		out = append(out, b)
	}
	return out
}

func (s *MemoryMetadataStore) GetPartition(topicName string, partitionID int32) (*PartitionRecord, bool) {
	key := partitionKey{Topic: topicName, PartitionID: partitionID}
	p, ok := s.partitions[key]
	return p, ok
}

func (s *MemoryMetadataStore) LastOffset() int64 {
	return s.offset
}
