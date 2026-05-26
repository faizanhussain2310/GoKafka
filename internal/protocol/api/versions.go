package api

import "github.com/faizan/kafka/internal/protocol"

// ApiVersionsRequest is sent by clients to check supported API versions
// API Key: 18
type ApiVersionsRequest struct {
	// Empty request body for v0-v2
}

// DecodeApiVersionsRequest decodes an ApiVersions request
func DecodeApiVersionsRequest(d *protocol.Decoder, version int16) (*ApiVersionsRequest, error) {
	// ApiVersions request has no body in versions 0-2
	// Version 3 adds client software name/version but we ignore for now
	return &ApiVersionsRequest{}, nil
}

// ApiVersionsResponse contains the list of supported API versions
type ApiVersionsResponse struct {
	ErrorCode   ErrorCode
	APIVersions []APIVersion
	ThrottleTimeMs int32 // v1+
}

// APIVersion represents a single API and its supported version range
type APIVersion struct {
	APIKey     int16
	MinVersion int16
	MaxVersion int16
}

// Encode encodes the ApiVersions response
func (r *ApiVersionsResponse) Encode(e *protocol.Encoder, version int16) {
	e.WriteInt16(int16(r.ErrorCode))
	
	// Write array length
	e.WriteInt32(int32(len(r.APIVersions)))
	
	for _, v := range r.APIVersions {
		e.WriteInt16(v.APIKey)
		e.WriteInt16(v.MinVersion)
		e.WriteInt16(v.MaxVersion)
	}
	
	// v1+ includes throttle time
	if version >= 1 {
		e.WriteInt32(r.ThrottleTimeMs)
	}
}

// NewApiVersionsResponse creates a response with all supported versions
func NewApiVersionsResponse() *ApiVersionsResponse {
	versions := make([]APIVersion, 0, len(SupportedVersions))
	for apiKey, versionRange := range SupportedVersions {
		versions = append(versions, APIVersion{
			APIKey:     apiKey,
			MinVersion: versionRange[0],
			MaxVersion: versionRange[1],
		})
	}
	
	return &ApiVersionsResponse{
		ErrorCode:      None,
		APIVersions:    versions,
		ThrottleTimeMs: 0,
	}
}
