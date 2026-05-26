package api

import "github.com/faizan/kafka/internal/protocol"

// JoinGroupRequest joins a consumer group
// API Key: 11
type JoinGroupRequest struct {
	GroupID          string
	SessionTimeoutMs int32
	RebalanceTimeoutMs int32 // v1+
	MemberID         string
	ProtocolType     string
	Protocols        []JoinGroupProtocol
}

// JoinGroupProtocol represents a protocol (assignment strategy)
type JoinGroupProtocol struct {
	Name     string
	Metadata []byte
}

// DecodeJoinGroupRequest decodes a JoinGroup request
func DecodeJoinGroupRequest(d *protocol.Decoder, version int16) (*JoinGroupRequest, error) {
	req := &JoinGroupRequest{}
	var err error

	req.GroupID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	req.SessionTimeoutMs, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}

	// v1+ includes rebalance timeout
	if version >= 1 {
		req.RebalanceTimeoutMs, err = d.ReadInt32()
		if err != nil {
			return nil, err
		}
	} else {
		req.RebalanceTimeoutMs = req.SessionTimeoutMs
	}

	req.MemberID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	req.ProtocolType, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	// Protocols array
	protocolCount, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.Protocols = make([]JoinGroupProtocol, protocolCount)
	for i := int32(0); i < protocolCount; i++ {
		protocol := JoinGroupProtocol{}

		protocol.Name, err = d.ReadString()
		if err != nil {
			return nil, err
		}

		protocol.Metadata, err = d.ReadBytes()
		if err != nil {
			return nil, err
		}

		req.Protocols[i] = protocol
	}

	return req, nil
}

// JoinGroupResponse contains the result of joining a group
type JoinGroupResponse struct {
	ErrorCode    ErrorCode
	GenerationID int32
	ProtocolName string
	LeaderID     string
	MemberID     string
	Members      []JoinGroupMember
}

// JoinGroupMember represents a member in the join response
type JoinGroupMember struct {
	MemberID string
	Metadata []byte
}

// Encode encodes the JoinGroup response
func (r *JoinGroupResponse) Encode(e *protocol.Encoder, version int16) {
	e.WriteInt16(int16(r.ErrorCode))
	e.WriteInt32(r.GenerationID)
	e.WriteString(r.ProtocolName)
	e.WriteString(r.LeaderID)
	e.WriteString(r.MemberID)

	// Members array
	e.WriteInt32(int32(len(r.Members)))
	for _, member := range r.Members {
		e.WriteString(member.MemberID)
		e.WriteBytes(member.Metadata)
	}
}

// SyncGroupRequest syncs group state
// API Key: 14
type SyncGroupRequest struct {
	GroupID      string
	GenerationID int32
	MemberID     string
	Assignments  []SyncGroupAssignment
}

// SyncGroupAssignment represents an assignment for a member
type SyncGroupAssignment struct {
	MemberID   string
	Assignment []byte
}

// DecodeSyncGroupRequest decodes a SyncGroup request
func DecodeSyncGroupRequest(d *protocol.Decoder, version int16) (*SyncGroupRequest, error) {
	req := &SyncGroupRequest{}
	var err error

	req.GroupID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	req.GenerationID, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.MemberID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	// Assignments array
	assignmentCount, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.Assignments = make([]SyncGroupAssignment, assignmentCount)
	for i := int32(0); i < assignmentCount; i++ {
		assignment := SyncGroupAssignment{}

		assignment.MemberID, err = d.ReadString()
		if err != nil {
			return nil, err
		}

		assignment.Assignment, err = d.ReadBytes()
		if err != nil {
			return nil, err
		}

		req.Assignments[i] = assignment
	}

	return req, nil
}

// SyncGroupResponse contains the assignment for this member
type SyncGroupResponse struct {
	ErrorCode  ErrorCode
	Assignment []byte
}

// Encode encodes the SyncGroup response
func (r *SyncGroupResponse) Encode(e *protocol.Encoder, version int16) {
	e.WriteInt16(int16(r.ErrorCode))
	e.WriteBytes(r.Assignment)
}

// HeartbeatRequest sends a heartbeat
// API Key: 12
type HeartbeatRequest struct {
	GroupID      string
	GenerationID int32
	MemberID     string
}

// DecodeHeartbeatRequest decodes a Heartbeat request
func DecodeHeartbeatRequest(d *protocol.Decoder, version int16) (*HeartbeatRequest, error) {
	req := &HeartbeatRequest{}
	var err error

	req.GroupID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	req.GenerationID, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}

	req.MemberID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	return req, nil
}

// HeartbeatResponse contains the heartbeat result
type HeartbeatResponse struct {
	ErrorCode ErrorCode
}

// Encode encodes the Heartbeat response
func (r *HeartbeatResponse) Encode(e *protocol.Encoder, version int16) {
	e.WriteInt16(int16(r.ErrorCode))
}

// LeaveGroupRequest leaves a consumer group
// API Key: 13
type LeaveGroupRequest struct {
	GroupID  string
	MemberID string
}

// DecodeLeaveGroupRequest decodes a LeaveGroup request
func DecodeLeaveGroupRequest(d *protocol.Decoder, version int16) (*LeaveGroupRequest, error) {
	req := &LeaveGroupRequest{}
	var err error

	req.GroupID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	req.MemberID, err = d.ReadString()
	if err != nil {
		return nil, err
	}

	return req, nil
}

// LeaveGroupResponse contains the result of leaving
type LeaveGroupResponse struct {
	ErrorCode ErrorCode
}

// Encode encodes the LeaveGroup response
func (r *LeaveGroupResponse) Encode(e *protocol.Encoder, version int16) {
	e.WriteInt16(int16(r.ErrorCode))
}
