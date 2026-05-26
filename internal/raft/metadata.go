// Package raft defines the KRaft metadata log record types and the MetadataStore
// interface used by the controller to read and write cluster state.
//
// # KRaft Background
//
// KRaft (KIP-500) replaced ZooKeeper as Kafka's metadata backend in Kafka 3.x.
// Instead of an external ZooKeeper quorum, Kafka brokers run an internal Raft
// consensus protocol. One or more brokers are designated "controller" nodes;
// they form a Raft group that owns the __cluster_metadata topic.
//
// Every mutation to cluster state — broker registration, topic creation, partition
// leader change, ISR change — is appended as a typed record to this log. All
// controller nodes apply the log in order, so they always agree on the current
// state of the cluster.
//
// # Log Record Types
//
// This package mirrors the real KRaft record schema. In the real implementation
// these are Kafka-encoded (not JSON), but the field names and semantics are the same.
//
// # Implementing D4
//
// To upgrade from the current MemoryMetadataStore to a real Raft-backed store:
//  1. Add dependency: go get go.etcd.io/etcd/raft/v3
//  2. Implement RaftMetadataStore (satisfies MetadataStore)
//     - On Apply: propose a Raft entry; wait for commit before returning
//     - On bootstrap: replay the Raft log to rebuild in-memory state
//  3. Replace NewMemoryMetadataStore() with NewRaftMetadataStore() in controller.go
//  4. Add the Raft tick loop and message transport (usually a dedicated gRPC port)
//
// The controller logic (controller.go) does not need to change — it only
// calls MetadataStore methods.
package raft

// RecordType identifies the kind of metadata change in a log entry.
type RecordType int8

const (
	RecordTypeBrokerRegistration RecordType = 1  // Broker announced itself
	RecordTypeBrokerFence        RecordType = 2  // Broker declared dead
	RecordTypeTopicRecord        RecordType = 3  // Topic created
	RecordTypePartitionRecord    RecordType = 4  // Partition assignment set
	RecordTypeISRChange          RecordType = 5  // ISR membership changed
	RecordTypeLeaderChange       RecordType = 6  // Partition leader changed
	RecordTypeRemoveTopic        RecordType = 7  // Topic deleted
	RecordTypeControllerChange   RecordType = 8  // Active controller changed
)

// MetadataRecord is a union type for all record kinds in the metadata log.
// Exactly one of the pointer fields is non-nil, matching the Type field.
type MetadataRecord struct {
	Type                RecordType
	BrokerRegistration  *BrokerRegistrationRecord
	BrokerFence         *BrokerFenceRecord
	Topic               *TopicRecord
	Partition           *PartitionRecord
	ISRChange           *ISRChangeRecord
	LeaderChange        *LeaderChangeRecord
	RemoveTopic         *RemoveTopicRecord
	ControllerChange    *ControllerChangeRecord
}

// BrokerRegistrationRecord is appended when a broker starts up and registers
// with the active controller. In ZooKeeper mode this was an ephemeral znode.
type BrokerRegistrationRecord struct {
	BrokerID  int32
	Host      string
	Port      int
	Rack      string  // availability zone — used for rack-aware replica placement
	Epoch     int64   // increments each time the broker restarts
}

// BrokerFenceRecord is appended when the controller determines a broker is dead.
// Brokers with a lower epoch than the fenced epoch are rejected.
type BrokerFenceRecord struct {
	BrokerID int32
	Epoch    int64
}

// TopicRecord is appended when a topic is created.
type TopicRecord struct {
	TopicID string // UUID in real Kafka; topic name here for simplicity
	Name    string
}

// PartitionRecord is appended when a partition's initial assignment is set,
// or when the assignment is updated (e.g. after reassignment).
type PartitionRecord struct {
	TopicID     string
	PartitionID int32
	LeaderID    int32
	LeaderEpoch int32
	Replicas    []int32 // all replica broker IDs
	ISR         []int32 // in-sync replica broker IDs
}

// ISRChangeRecord is appended when a replica joins or leaves the ISR.
// This happens frequently (every time a follower falls behind or catches up)
// so it gets its own compact record type.
type ISRChangeRecord struct {
	TopicID         string
	PartitionID     int32
	NewISR          []int32
	LeaderEpoch     int32
	ControllerEpoch int32
}

// LeaderChangeRecord is appended when the controller elects a new partition leader.
// The new leader's epoch is incremented to fence any zombie leader from the old epoch.
type LeaderChangeRecord struct {
	TopicID         string
	PartitionID     int32
	NewLeaderID     int32
	LeaderEpoch     int32
	ControllerEpoch int32
}

// RemoveTopicRecord is appended when a topic is deleted.
type RemoveTopicRecord struct {
	TopicID string
}

// ControllerChangeRecord is appended when the active controller changes.
// All brokers watch for this to know who to send LeaderAndIsr requests to.
type ControllerChangeRecord struct {
	NewControllerID int32
	ControllerEpoch int32
}
