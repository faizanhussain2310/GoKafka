package topic

import (
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/faizan/kafka/internal/storage"
)

// Partition represents a single partition of a topic.
// It wraps the storage.Log and adds ISR tracking for replication.
//
// ISR (In-Sync Replicas) invariant:
//   - A replica is in-sync if its LEO (Log End Offset) is within
//     replicaMaxLagMs of the leader's LEO.
//   - The HighWatermark advances to the minimum LEO across all ISR members.
//   - Consumers can only read up to the HighWatermark (data is "committed"
//     only when all ISR members have it).
type Partition struct {
	ID          int32
	Log         *storage.Log
	LeaderID    int32
	LeaderEpoch int32 // increments on every leader change
	ReplicaIDs  []int32
	mu          sync.RWMutex

	// ISR tracking (D2)
	isr             []int32
	replicaLEOs     map[int32]int64     // brokerID -> last known LEO
	replicaLastSeen map[int32]time.Time // brokerID -> last fetch time
	highWatermark   int64               // committed offset — min LEO across ISR
	replicaMaxLagMs int64               // replicas lagging beyond this are removed from ISR
}

// NewPartition creates a new partition, opening or creating its storage log.
func NewPartition(topicName string, partitionID int32, dataDir string, leaderID int32) (*Partition, error) {
	partitionDir := filepath.Join(dataDir, fmt.Sprintf("%s-%d", topicName, partitionID))

	log, err := storage.NewLog(partitionDir, storage.DefaultLogConfig())
	if err != nil {
		return nil, fmt.Errorf("failed to create log: %w", err)
	}

	p := &Partition{
		ID:              partitionID,
		Log:             log,
		LeaderID:        leaderID,
		LeaderEpoch:     0,
		ReplicaIDs:      []int32{leaderID},
		isr:             []int32{leaderID},
		replicaLEOs:     map[int32]int64{leaderID: 0},
		replicaLastSeen: map[int32]time.Time{leaderID: time.Now()},
		highWatermark:   log.LEO(),
		replicaMaxLagMs: 10000, // 10 seconds default
	}
	return p, nil
}

// Append appends a record batch to the partition log.
// After appending, the leader's own LEO is updated and the HW may advance
// if this is a single-replica partition.
func (p *Partition) Append(batch *storage.RecordBatch) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	baseOffset, err := p.Log.Append(batch)
	if err != nil {
		return 0, err
	}

	// Update leader's own LEO
	leaderLEO := p.Log.LEO()
	p.replicaLEOs[p.LeaderID] = leaderLEO
	p.replicaLastSeen[p.LeaderID] = time.Now()

	// If the leader is the only ISR member (single-broker), advance HW immediately
	p.advanceHighWatermarkLocked()

	return baseOffset, nil
}

// Read reads record batches from the partition starting at startOffset.
// Consumers may only read up to the HighWatermark.
func (p *Partition) Read(startOffset int64, maxBytes int) ([]*storage.RecordBatch, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.Log.Read(startOffset, maxBytes)
}

// UpdateReplicaLEO is called when a follower fetches from this leader.
// It records the follower's LEO, advances the HighWatermark if possible,
// and adds the replica back to ISR if it had been removed for lagging.
func (p *Partition) UpdateReplicaLEO(replicaID int32, leo int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.replicaLEOs[replicaID] = leo
	p.replicaLastSeen[replicaID] = time.Now()

	// Re-add to ISR if it had fallen behind and is now caught up
	if !p.isInISR(replicaID) && leo >= p.Log.LEO() {
		p.isr = append(p.isr, replicaID)
		fmt.Printf("Partition %d: replica %d rejoined ISR (LEO=%d)\n", p.ID, replicaID, leo)
	}

	p.advanceHighWatermarkLocked()
}

// CheckISRHealth removes replicas from ISR that have not fetched recently.
// Called periodically by the controller or a background goroutine.
func (p *Partition) CheckISRHealth() {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	lagLimit := time.Duration(p.replicaMaxLagMs) * time.Millisecond

	newISR := p.isr[:0:len(p.isr)]
	for _, rid := range p.isr {
		if rid == p.LeaderID {
			newISR = append(newISR, rid) // Leader never removed from ISR
			continue
		}
		lastSeen, ok := p.replicaLastSeen[rid]
		if !ok || now.Sub(lastSeen) > lagLimit {
			fmt.Printf("Partition %d: replica %d removed from ISR (last seen %v ago)\n",
				p.ID, rid, now.Sub(lastSeen).Round(time.Millisecond))
		} else {
			newISR = append(newISR, rid)
		}
	}
	p.isr = newISR
}

// advanceHighWatermarkLocked recomputes the HighWatermark as the minimum LEO
// across all ISR members. Must be called with p.mu held (write lock).
func (p *Partition) advanceHighWatermarkLocked() {
	if len(p.isr) == 0 {
		return
	}

	minLEO := int64(^uint64(0) >> 1) // MaxInt64
	for _, rid := range p.isr {
		if leo, ok := p.replicaLEOs[rid]; ok && leo < minLEO {
			minLEO = leo
		}
	}

	if minLEO > p.highWatermark {
		p.highWatermark = minLEO
	}
}

// isInISR returns whether replicaID is currently in the ISR.
// Must be called with p.mu held.
func (p *Partition) isInISR(replicaID int32) bool {
	for _, rid := range p.isr {
		if rid == replicaID {
			return true
		}
	}
	return false
}

// AddReplica registers a new replica for this partition.
// Called by the controller when a new broker joins the cluster.
func (p *Partition) AddReplica(replicaID int32) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, rid := range p.ReplicaIDs {
		if rid == replicaID {
			return // Already known
		}
	}
	p.ReplicaIDs = append(p.ReplicaIDs, replicaID)
	p.replicaLEOs[replicaID] = 0
	p.replicaLastSeen[replicaID] = time.Time{} // Not yet seen
	// New replicas start outside ISR; they join once caught up (UpdateReplicaLEO)
}

// TransferLeadership changes the leader to a new broker (called by controller on failover).
func (p *Partition) TransferLeadership(newLeaderID int32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.LeaderID = newLeaderID
	p.LeaderEpoch++
	fmt.Printf("Partition %d: leadership transferred to broker %d (epoch %d)\n",
		p.ID, newLeaderID, p.LeaderEpoch)
}

// HighWatermark returns the committed high watermark offset.
// Consumers may only read records below this offset.
func (p *Partition) HighWatermark() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.highWatermark
}

// LogEndOffset returns the leader's current LEO (next offset to be written).
func (p *Partition) LogEndOffset() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.Log.LEO()
}

// LogStartOffset returns the offset of the first record in the log.
func (p *Partition) LogStartOffset() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.Log.LogStartOffset()
}

// IsLeader returns true if brokerID is the current leader for this partition.
func (p *Partition) IsLeader(brokerID int32) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.LeaderID == brokerID
}

// GetLeader returns the current leader broker ID.
func (p *Partition) GetLeader() int32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.LeaderID
}

// GetLeaderEpoch returns the current leader epoch.
func (p *Partition) GetLeaderEpoch() int32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.LeaderEpoch
}

// GetReplicas returns a copy of the replica broker IDs.
func (p *Partition) GetReplicas() []int32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	replicas := make([]int32, len(p.ReplicaIDs))
	copy(replicas, p.ReplicaIDs)
	return replicas
}

// GetISR returns a copy of the in-sync replica broker IDs.
func (p *Partition) GetISR() []int32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	isr := make([]int32, len(p.isr))
	copy(isr, p.isr)
	return isr
}

// Close closes the partition's storage log.
func (p *Partition) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.Log.Close()
}
