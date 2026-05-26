package network

import (
	"fmt"
	"net"
	"sync"
)

// Server is a TCP server that accepts Kafka protocol connections
type Server struct {
	addr     string
	handler  RequestHandler
	listener net.Listener
	wg       sync.WaitGroup
	shutdown chan struct{}
}

// NewServer creates a new Kafka protocol server
func NewServer(addr string, handler RequestHandler) *Server {
	return &Server{
		addr:     addr,
		handler:  handler,
		shutdown: make(chan struct{}),
	}
}

// Start starts the server
func (s *Server) Start() error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", s.addr, err)
	}
	s.listener = listener
	
	fmt.Printf("Kafka broker listening on %s\n", s.addr)
	
	// Accept loop
	go s.acceptLoop()
	
	return nil
}

// acceptLoop accepts incoming connections
func (s *Server) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.shutdown:
				return
			default:
				fmt.Printf("Error accepting connection: %v\n", err)
				continue
			}
		}
		
		// Handle connection in a goroutine
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			c := NewConnection(conn, s.handler)
			c.Handle()
		}()
	}
}

// Stop gracefully stops the server
func (s *Server) Stop() error {
	close(s.shutdown)
	
	if s.listener != nil {
		s.listener.Close()
	}
	
	// Wait for all connections to finish
	s.wg.Wait()
	
	return nil
}
