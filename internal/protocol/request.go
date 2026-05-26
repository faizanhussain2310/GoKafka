package protocol

// RequestHeader represents the standard Kafka request header
// Wire format:
//   [0..3]   int32   — total byte length (not included in this struct)
//   [4..5]   int16   — API key
//   [6..7]   int16   — API version
//   [8..11]  int32   — correlation ID
//   [12..]   string  — client ID (nullable)
type RequestHeader struct {
	APIKey        int16
	APIVersion    int16
	CorrelationID int32
	ClientID      string
}

// DecodeRequestHeader reads a request header from the decoder
func DecodeRequestHeader(d *Decoder) (*RequestHeader, error) {
	apiKey, err := d.ReadInt16()
	if err != nil {
		return nil, err
	}
	apiVersion, err := d.ReadInt16()
	if err != nil {
		return nil, err
	}
	correlationID, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}
	clientID, err := d.ReadString()
	if err != nil {
		return nil, err
	}

	return &RequestHeader{
		APIKey:        apiKey,
		APIVersion:    apiVersion,
		CorrelationID: correlationID,
		ClientID:      clientID,
	}, nil
}

// ResponseHeader represents the standard Kafka response header
// Wire format:
//   [0..3]   int32   — total byte length (not included in this struct)
//   [4..7]   int32   — correlation ID
type ResponseHeader struct {
	CorrelationID int32
}

// Encode writes the response header
func (h *ResponseHeader) Encode(e *Encoder) {
	e.WriteInt32(h.CorrelationID)
}
