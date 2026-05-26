package coordinator

import (
	"fmt"
	"sync"
	"time"
)

// GroupState represents the state of a consumer group
type GroupState int

const (
	Empty GroupState = iota
	PreparingRebalance
	CompletingRebalance
	Stable
	Dead
)

func (s GroupState) String() string {
	switch s {
	case Empty:
		return "Empty"
	case PreparingRebalance:
		return "PreparingRebalance"
	case Stable:
		return "Stable"
	case Dead:
		return "Dead"
	default:
		return "Unknown"
	}
}

// MemberMetadata represents metadata for a group member
type MemberMetadata struct {
	MemberID       string
	ClientID       string
	ClientHost     string
	SessionTimeout time.Duration
	RebalanceTimeout time.Duration
	Subscription   []string // Topics subscribed to
	Assignment     []byte   // Partition assignment
	LastHeartbeat  time.Time
}

// Group represents a consumer group
type Group struct {
	GroupID          string
	State            GroupState
	Generation       int32
	LeaderID         string
	ProtocolType     string
	ProtocolName     string
	Members          map[string]*MemberMetadata
	PendingMembers   map[string]*MemberMetadata
	mu               sync.RWMutex
}

// NewGroup creates a new consumer group
func NewGroup(groupID string) *Group {
	return &Group{
		GroupID:        groupID,
		State:          Empty,
		Generation:     0,
		Members:        make(map[string]*MemberMetadata),
		PendingMembers: make(map[string]*MemberMetadata),
	}
}

// AddMember adds a member to the group
func (g *Group) AddMember(memberID string, metadata *MemberMetadata) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.State == Stable {
		// Trigger rebalance
		g.State = PreparingRebalance
		g.PendingMembers[memberID] = metadata
	} else {
		g.PendingMembers[memberID] = metadata
	}
}

// RemoveMember removes a member from the group
func (g *Group) RemoveMember(memberID string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	delete(g.Members, memberID)
	delete(g.PendingMembers, memberID)

	if len(g.Members) == 0 {
		g.State = Empty
	} else if g.State == Stable {
		g.State = PreparingRebalance
	}
}

// CompleteRebalance completes the rebalance
func (g *Group) CompleteRebalance() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.State != CompletingRebalance {
		return fmt.Errorf("group not in CompletingRebalance state")
	}

	// Move pending members to members
	g.Members = g.PendingMembers
	g.PendingMembers = make(map[string]*MemberMetadata)
	g.Generation++
	g.State = Stable

	return nil
}

// GetMember gets a member
func (g *Group) GetMember(memberID string) (*MemberMetadata, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	member, ok := g.Members[memberID]
	return member, ok
}

// AllMembersJoined checks if all members have joined
func (g *Group) AllMembersJoined(expectedCount int) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()

	return len(g.PendingMembers) >= expectedCount
}

// UpdateHeartbeat updates the last heartbeat time for a member
func (g *Group) UpdateHeartbeat(memberID string) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	member, ok := g.Members[memberID]
	if !ok {
		return fmt.Errorf("member not found")
	}

	member.LastHeartbeat = time.Now()
	return nil
}

// PrepareForSync transitions the group to CompletingRebalance and records the
// leader and negotiated protocol.  Must be called under no external lock;
// g.mu is acquired internally.
func (g *Group) PrepareForSync(leaderID, protocolName string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.State = CompletingRebalance
	g.LeaderID = leaderID
	g.ProtocolName = protocolName
}

// JoinGroupInfo returns the fields needed to build a JoinGroup response, all
// read atomically under g.mu.
func (g *Group) JoinGroupInfo() (generation int32, protocolName, leaderID string, pendingMembers map[string]*MemberMetadata) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	// Return a shallow copy of PendingMembers so the caller can iterate without
	// holding the lock.
	membersCopy := make(map[string]*MemberMetadata, len(g.PendingMembers))
	for k, v := range g.PendingMembers {
		membersCopy[k] = v
	}
	return g.Generation, g.ProtocolName, g.LeaderID, membersCopy
}

// CheckSessionTimeouts checks for expired sessions
func (g *Group) CheckSessionTimeouts() []string {
	g.mu.Lock()
	defer g.mu.Unlock()

	var expired []string
	now := time.Now()

	for memberID, member := range g.Members {
		if now.Sub(member.LastHeartbeat) > member.SessionTimeout {
			expired = append(expired, memberID)
		}
	}

	return expired
}
