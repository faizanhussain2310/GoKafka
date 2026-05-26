package coordinator

import (
	"fmt"
	"sync"
	"time"
)

// Coordinator manages consumer groups
type Coordinator struct {
	groups map[string]*Group
	mu     sync.RWMutex
}

// NewCoordinator creates a new group coordinator
func NewCoordinator() *Coordinator {
	return &Coordinator{
		groups: make(map[string]*Group),
	}
}

// GetOrCreateGroup gets or creates a group
func (c *Coordinator) GetOrCreateGroup(groupID string) *Group {
	c.mu.Lock()
	defer c.mu.Unlock()

	group, exists := c.groups[groupID]
	if !exists {
		group = NewGroup(groupID)
		c.groups[groupID] = group
	}

	return group
}

// GetGroup gets a group
func (c *Coordinator) GetGroup(groupID string) (*Group, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	group, exists := c.groups[groupID]
	if !exists {
		return nil, fmt.Errorf("group not found")
	}

	return group, nil
}

// StartSessionTimeoutChecker starts a goroutine to check for session timeouts.
// The goroutine exits when stopCh is closed (pass ctx.Done()).
func (c *Coordinator) StartSessionTimeoutChecker(stopCh <-chan struct{}) {
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				c.checkAllSessionTimeouts()
			case <-stopCh:
				return
			}
		}
	}()
}

// checkAllSessionTimeouts checks session timeouts for all groups
func (c *Coordinator) checkAllSessionTimeouts() {
	c.mu.RLock()
	groups := make([]*Group, 0, len(c.groups))
	for _, group := range c.groups {
		groups = append(groups, group)
	}
	c.mu.RUnlock()

	for _, group := range groups {
		expired := group.CheckSessionTimeouts()
		for _, memberID := range expired {
			fmt.Printf("Member %s in group %s expired\n", memberID, group.GroupID)
			group.RemoveMember(memberID)
		}
	}
}

// AssignPartitions assigns partitions to members using range strategy
func AssignPartitionsRange(members map[string]*MemberMetadata, topicPartitions map[string]int32) map[string][]TopicPartition {
	assignments := make(map[string][]TopicPartition)

	// Get all topics
	var topics []string
	for topic := range topicPartitions {
		topics = append(topics, topic)
	}

	// Get member IDs in sorted order
	var memberIDs []string
	for memberID := range members {
		memberIDs = append(memberIDs, memberID)
	}

	// For each topic, divide partitions among members
	for _, topic := range topics {
		partitionCount := topicPartitions[topic]
		partitionsPerMember := int(partitionCount) / len(memberIDs)
		extraPartitions := int(partitionCount) % len(memberIDs)

		partitionIdx := int32(0)
		for i, memberID := range memberIDs {
			count := partitionsPerMember
			if i < extraPartitions {
				count++
			}

			for j := 0; j < count; j++ {
				if assignments[memberID] == nil {
					assignments[memberID] = []TopicPartition{}
				}
				assignments[memberID] = append(assignments[memberID], TopicPartition{
					Topic:     topic,
					Partition: partitionIdx,
				})
				partitionIdx++
			}
		}
	}

	return assignments
}

// TopicPartition represents a topic-partition pair
type TopicPartition struct {
	Topic     string
	Partition int32
}
