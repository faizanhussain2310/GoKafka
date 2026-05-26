package network

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/faizan/kafka/internal/protocol"
)

// Connection represents a client connection
type Connection struct {
	conn      net.Conn
	handler   RequestHandler
	readTimeout  time.Duration
	writeTimeout time.Duration
}

// NewConnection creates a new connection wrapper
func NewConnection(conn net.Conn, handler RequestHandler) *Connection {
	return &Connection{
		conn:         conn,
		handler:      handler,
		readTimeout:  30 * time.Second,
		writeTimeout: 30 * time.Second,
	}
}

// Handle processes requests on this connection until it closes
func (c *Connection) Handle() {
	defer c.conn.Close()
	
	for {
		// Read the frame length (4 bytes, big-endian)
		if err := c.conn.SetReadDeadline(time.Now().Add(c.readTimeout)); err != nil {
			return
		}
		
		var frameLen int32
		if err := binary.Read(c.conn, binary.BigEndian, &frameLen); err != nil {
			if err != io.EOF {
				fmt.Printf("Error reading frame length: %v\n", err)
			}
			return
		}
		
		if frameLen <= 0 || frameLen > 100*1024*1024 { // 100MB max
			fmt.Printf("Invalid frame length: %d\n", frameLen)
			return
		}
		
		// Read the frame payload
		payload := make([]byte, frameLen)
		if _, err := io.ReadFull(c.conn, payload); err != nil {
			fmt.Printf("Error reading frame payload: %v\n", err)
			return
		}
		
		// Decode request header
		decoder := protocol.NewDecoder(payload)
		header, err := protocol.DecodeRequestHeader(decoder)
		if err != nil {
			fmt.Printf("Error decoding request header: %v\n", err)
			return
		}
		
		// Handle the request
		response := c.handler.HandleRequest(header, decoder)
		
		// Write the response
		if err := c.writeResponse(header.CorrelationID, response); err != nil {
			fmt.Printf("Error writing response: %v\n", err)
			return
		}
	}
}

// writeResponse writes a response frame
func (c *Connection) writeResponse(correlationID int32, responseBody []byte) error {
	if err := c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
		return err
	}
	
	// Build response: length (4 bytes) + correlation ID (4 bytes) + response body
	encoder := protocol.NewEncoder()
	encoder.WriteInt32(correlationID)
	encoder.WriteRawBytes(responseBody)
	
	responseBytes := encoder.Bytes()
	totalLen := int32(len(responseBytes))
	
	// Write length prefix
	if err := binary.Write(c.conn, binary.BigEndian, totalLen); err != nil {
		return err
	}
	
	// Write response
	if _, err := c.conn.Write(responseBytes); err != nil {
		return err
	}
	
	return nil
}
