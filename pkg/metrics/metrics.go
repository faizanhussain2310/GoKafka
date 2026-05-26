package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Broker metrics
	BytesInPerSec = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kafka_server_bytes_in_total",
		Help: "Total bytes received by the broker",
	})

	BytesOutPerSec = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kafka_server_bytes_out_total",
		Help: "Total bytes sent by the broker",
	})

	MessagesInPerSec = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kafka_server_messages_in_total",
		Help: "Total messages received by the broker",
	})

	// Request metrics
	RequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_server_requests_total",
		Help: "Total number of requests by API key",
	}, []string{"api_key"})

	RequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kafka_server_request_duration_seconds",
		Help:    "Request duration in seconds",
		Buckets: prometheus.DefBuckets,
	}, []string{"api_key"})

	// Topic metrics
	PartitionCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "kafka_server_partition_count",
		Help: "Number of partitions on this broker",
	})

	// Consumer group metrics
	ConsumerGroupCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "kafka_server_consumer_group_count",
		Help: "Number of consumer groups",
	})

	ConsumerGroupMembers = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_server_consumer_group_members",
		Help: "Number of members in consumer group",
	}, []string{"group_id"})
)
