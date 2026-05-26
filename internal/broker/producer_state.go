package broker

import (
	"sync"

	"github.com/faizan/kafka/internal/protocol/api"
)

// producerKey uniquely identifies a producer instance.
// A new epoch is assigned each time a producer reconnects, so
// (ProducerID, ProducerEpoch) is the correct deduplication key.
type producerKey struct {
	ProducerID    int64
	ProducerEpoch int16
}

// producerState tracks the last-seen sequence number for a producer.
type producerState struct {
	LastSequence int32 // BaseSequence of last accepted batch
	LastCount    int32 // record count of last accepted batch
}

// ProducerStateManager enforces producer idempotency by tracking
// per-producer sequence numbers and rejecting duplicates or gaps.
//
// Real Kafka also persists this state to disk and replicates it via
// the leader epoch mechanism. Here we keep it in memory — sufficient
// for a single-broker setup where restarts are clean.
type ProducerStateManager struct {
	mu    sync.Mutex
	state map[producerKey]*producerState
}

// NewProducerStateManager creates a new manager.
func NewProducerStateManager() *ProducerStateManager {
	return &ProducerStateManager{
		state: make(map[producerKey]*producerState),
	}
}

// CheckAndUpdate validates the incoming batch's sequence number against the
// known producer state and updates the state if valid.
//
// Returns api.None if the batch is accepted, a non-zero ErrorCode otherwise.
//
// Rules (matching Kafka broker behaviour):
//   - ProducerID == -1  → non-idempotent producer, always accept
//   - First batch ever  → BaseSequence must be 0
//   - Next in order     → BaseSequence == lastSequence + lastCount
//   - Duplicate         → BaseSequence <= last accepted end → DuplicateSequenceNumber
//   - Gap               → BaseSequence >  expected next    → OutOfOrderSequenceNumber
func (m *ProducerStateManager) CheckAndUpdate(producerID int64, producerEpoch int16, baseSequence int32, recordCount int) api.ErrorCode {
	// Non-idempotent producers bypass dedup
	if producerID == -1 {
		return api.None
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	key := producerKey{ProducerID: producerID, ProducerEpoch: producerEpoch}
	prev, exists := m.state[key]

	if !exists {
		if baseSequence != 0 {
			return api.OutOfOrderSequenceNumber
		}
		m.state[key] = &producerState{LastSequence: baseSequence, LastCount: int32(recordCount)}
		return api.None
	}

	expectedNext := prev.LastSequence + prev.LastCount

	if baseSequence < expectedNext {
		// Duplicate — producer retried a batch we already wrote
		return api.DuplicateSequenceNumber
	}
	if baseSequence > expectedNext {
		// Gap — records were lost between producer and broker
		return api.OutOfOrderSequenceNumber
	}

	// Exactly expectedNext — correct next batch
	prev.LastSequence = baseSequence
	prev.LastCount = int32(recordCount)
	return api.None
}
