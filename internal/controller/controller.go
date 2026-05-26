// Package controller implements the Kafka broker controller.
//
// In a Kafka cluster, exactly one broker is the "active controller" at any time.
// It is responsible for:
//   1. Maintaining the cluster membership (which brokers are alive)
//   2. Electing partition leaders when a broker joins or fails
//   3. Updating all brokers about the new partition assignments (LeaderAndIsr API)
//
// In real Kafka (KRaft mode), controller election and cluster state are stored in
// a distributed Raft log shared by all brokers. Here we implement a single-process
// controller suitable for single-broker and simple multi-broker testing.
// Plugging in the etcd/raft library (D4) replaces the in-memory state below with
// a replicated log.
//
// Controller lifecycle:
//   - Broker starts → calls controller.RegisterBroker()
//   - Controller assigns that broker as leader for some partitions
//   - Broker fails (heartbeat timeout) → controller elects a new leader from ISR
//   - New leader is notified via the LeaderAndIsr API (API key 4)
package controller

import (
	"fmt"
	"sync"
	"time"
)

// BrokerInfo holds registration data for a broker.
type BrokerInfo struct {
	ID            int32
	Host          string
	Port          int
	LastHeartbeat time.Time
	Alive         bool
}

// PartitionAssignment records the current leader and ISR for one partition.
type PartitionAssignment struct {
	Topic       string
	PartitionID int32
	LeaderID    int32
	ISR         []int32
	LeaderEpoch int32
}

// LeaderAndIsrNotification carries the new leadership state for one partition.
// The controller delivers this to the local broker via a registered callback so
// the broker can update its in-memory Partition objects without a network round-trip.
// In a real multi-process cluster the controller would instead send API key 4
// (LeaderAndIsr) over TCP to every affected broker.
type LeaderAndIsrNotification struct {
	Topic       string
	PartitionID int32
	NewLeaderID int32
	ISR         []int32
	LeaderEpoch int32
}

// LeaderChangeHandler is called (in a new goroutine) when a partition gets a new leader.
type LeaderChangeHandler func(LeaderAndIsrNotification)

// Controller manages cluster membership and partition leadership.
type Controller struct {
	mu                 sync.RWMutex
	brokers            map[int32]*BrokerInfo
	assignments        map[partitionKey]*PartitionAssignment
	heartbeatTimeoutMs int64
	controllerEpoch    int32
	onLeaderChange     LeaderChangeHandler
	// In D4 (KRaft), this state lives in a replicated Raft log, not a local map.
}

type partitionKey struct {
	Topic       string
	PartitionID int32
}

// NewController creates a controller.
func NewController(heartbeatTimeoutMs int64) *Controller {
	return &Controller{
		brokers:            make(map[int32]*BrokerInfo),
		assignments:        make(map[partitionKey]*PartitionAssignment),
		heartbeatTimeoutMs: heartbeatTimeoutMs,
	}
}

// RegisterBroker adds a broker to the cluster. Called when a broker starts up
// and announces itself (in KRaft, this is a BrokerRegistration record in the metadata log).
func (c *Controller) RegisterBroker(id int32, host string, port int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.brokers[id] = &BrokerInfo{
		ID:            id,
		Host:          host,
		Port:          port,
		LastHeartbeat: time.Now(),
		Alive:         true,
	}
	fmt.Printf("Controller: broker %d registered (%s:%d)\n", id, host, port)
}

// Heartbeat updates the last-seen time for a broker.
// In real Kafka, brokers send periodic heartbeats to the controller.
func (c *Controller) Heartbeat(brokerID int32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if b, ok := c.brokers[brokerID]; ok {
		b.LastHeartbeat = time.Now()
		b.Alive = true
	}
}

// CheckBrokerHealth marks brokers as dead if they've missed heartbeats,
// then triggers leader election for their partitions.
// Should be called periodically (e.g. every heartbeatTimeoutMs / 2).
func (c *Controller) CheckBrokerHealth() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	timeout := time.Duration(c.heartbeatTimeoutMs) * time.Millisecond

	for id, b := range c.brokers {
		if b.Alive && now.Sub(b.LastHeartbeat) > timeout {
			b.Alive = false
			fmt.Printf("Controller: broker %d declared dead (last heartbeat %v ago)\n",
				id, now.Sub(b.LastHeartbeat).Round(time.Millisecond))
			c.handleBrokerFailureLocked(id)
		}
	}
}

// handleBrokerFailureLocked triggers leader election for all partitions
// where the failed broker was leader. Must be called with c.mu held.
func (c *Controller) handleBrokerFailureLocked(deadBrokerID int32) {
	c.controllerEpoch++

	for key, assign := range c.assignments {
		if assign.LeaderID != deadBrokerID {
			continue
		}

		// Pick first live ISR member as new leader
		newLeader := c.electFromISR(assign.ISR, deadBrokerID)
		if newLeader == -1 {
			fmt.Printf("Controller: partition %s-%d has no live ISR members — OFFLINE\n",
				key.Topic, key.PartitionID)
			continue
		}

		// Remove dead broker from ISR
		newISR := make([]int32, 0, len(assign.ISR))
		for _, rid := range assign.ISR {
			if rid != deadBrokerID {
				newISR = append(newISR, rid)
			}
		}

		assign.LeaderID = newLeader
		assign.ISR = newISR
		assign.LeaderEpoch++

		fmt.Printf("Controller: partition %s-%d new leader → broker %d (epoch %d)\n",
			key.Topic, key.PartitionID, newLeader, assign.LeaderEpoch)

		// Notify the local broker of the new leader via the registered callback.
		// We run it in a goroutine to avoid deadlocking on c.mu (the callback may
		// call back into the broker which in turn may call GetAssignment).
		if c.onLeaderChange != nil {
			handler := c.onLeaderChange
			notif := LeaderAndIsrNotification{
				Topic:       key.Topic,
				PartitionID: key.PartitionID,
				NewLeaderID: newLeader,
				ISR:         append([]int32{}, newISR...),
				LeaderEpoch: assign.LeaderEpoch,
			}
			go handler(notif)
		}
	}
}

// electFromISR picks the first live ISR member excluding the dead broker.
func (c *Controller) electFromISR(isr []int32, exclude int32) int32 {
	for _, rid := range isr {
		if rid == exclude {
			continue
		}
		if b, ok := c.brokers[rid]; ok && b.Alive {
			return rid
		}
	}
	return -1
}

// SetLeaderChangeHandler registers a callback that is invoked (in a new goroutine)
// whenever a partition gets a new leader. Must be called before StartHealthChecker.
func (c *Controller) SetLeaderChangeHandler(h LeaderChangeHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onLeaderChange = h
}

// AssignPartition registers the initial assignment for a partition.
// Called when a topic is created.
func (c *Controller) AssignPartition(topicName string, partitionID int32, leaderID int32, isr []int32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := partitionKey{Topic: topicName, PartitionID: partitionID}
	c.assignments[key] = &PartitionAssignment{
		Topic:       topicName,
		PartitionID: partitionID,
		LeaderID:    leaderID,
		ISR:         append([]int32{}, isr...),
		LeaderEpoch: 0,
	}
}

// GetAssignment returns the current assignment for a partition.
func (c *Controller) GetAssignment(topicName string, partitionID int32) (*PartitionAssignment, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	key := partitionKey{Topic: topicName, PartitionID: partitionID}
	assign, ok := c.assignments[key]
	if !ok {
		return nil, false
	}
	// Return a copy
	result := *assign
	result.ISR = append([]int32{}, assign.ISR...)
	return &result, true
}

// StartHealthChecker runs a background goroutine that periodically checks broker health.
func (c *Controller) StartHealthChecker(stopCh <-chan struct{}) {
	interval := time.Duration(c.heartbeatTimeoutMs/2) * time.Millisecond
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.CheckBrokerHealth()
			case <-stopCh:
				return
			}
		}
	}()
}
