package network

import "github.com/faizan/kafka/internal/protocol"

// RequestHandler processes incoming requests
type RequestHandler interface {
	HandleRequest(header *protocol.RequestHeader, body *protocol.Decoder) []byte
}
