package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/faizan/kafka/internal/broker"
	"github.com/faizan/kafka/internal/network"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	// Parse command-line flags
	addr        := flag.String("addr", "localhost:9092", "Address to listen on")
	brokerID    := flag.Int("broker-id", 0, "Broker ID")
	host        := flag.String("host", "localhost", "Advertised host")
	port        := flag.Int("port", 9092, "Advertised port")
	dataDir     := flag.String("data-dir", "./data", "Data directory for logs")
	metricsAddr := flag.String("metrics-addr", "localhost:9093", "Address for Prometheus /metrics endpoint")
	// --replica-of: comma-separated list of "topic:partition:leaderHost:leaderPort"
	// Example: --replica-of "orders:0:broker0:9092,orders:1:broker0:9092"
	// Use this on follower brokers to start replication from the leader.
	// In D4 (KRaft), the controller will issue this automatically.
	replicaOf := flag.String("replica-of", "", "Partitions to replicate: topic:partition:host:port,...")
	flag.Parse()

	absDataDir, err := filepath.Abs(*dataDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to get absolute path: %v\n", err)
		os.Exit(1)
	}

	if err := os.MkdirAll(absDataDir, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create data directory: %v\n", err)
		os.Exit(1)
	}

	// Start Prometheus metrics HTTP server (B1)
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("OK"))
		})
		fmt.Printf("Metrics server listening on http://%s/metrics\n", *metricsAddr)
		if err := http.ListenAndServe(*metricsAddr, mux); err != nil {
			fmt.Fprintf(os.Stderr, "Metrics server error: %v\n", err)
		}
	}()

	// Create the broker handler
	h := broker.NewHandler(int32(*brokerID), *host, int32(*port), absDataDir)

	// Create and start the Kafka protocol server
	server := network.NewServer(*addr, h)
	if err := server.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start server: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Kafka broker started (ID: %d)\n", *brokerID)
	fmt.Printf("Listening on %s\n", *addr)
	fmt.Printf("Advertised as %s:%d\n", *host, *port)
	fmt.Printf("Data directory: %s\n", absDataDir)
	fmt.Printf("Metrics: http://%s/metrics\n", *metricsAddr)

	// D1: Start follower replication for any partitions specified via --replica-of
	if *replicaOf != "" {
		for _, entry := range strings.Split(*replicaOf, ",") {
			parts := strings.Split(strings.TrimSpace(entry), ":")
			if len(parts) != 4 {
				fmt.Fprintf(os.Stderr, "Invalid --replica-of entry %q (want topic:partition:host:port)\n", entry)
				continue
			}
			topicName := parts[0]
			partID64, err := strconv.ParseInt(parts[1], 10, 32)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Invalid partition in --replica-of %q: %v\n", entry, err)
				continue
			}
			leaderAddr := parts[2] + ":" + parts[3]
			if err := h.StartFollowerReplication(topicName, int32(partID64), leaderAddr); err != nil {
				fmt.Fprintf(os.Stderr, "Failed to start replication for %s-%d: %v\n", topicName, int32(partID64), err)
			}
		}
	}

	// Wait for shutdown signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	fmt.Println("\nShutting down...")

	if err := h.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "Error closing handler: %v\n", err)
	}

	if err := server.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "Error during shutdown: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Shutdown complete")
}
