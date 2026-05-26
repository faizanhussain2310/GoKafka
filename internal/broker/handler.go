package broker

import (
	"context"
	"fmt"
	"time"

	"github.com/faizan/kafka/internal/controller"
	"github.com/faizan/kafka/internal/coordinator"
	"github.com/faizan/kafka/internal/protocol"
	"github.com/faizan/kafka/internal/protocol/api"
	"github.com/faizan/kafka/internal/replication"
	"github.com/faizan/kafka/internal/storage"
	"github.com/faizan/kafka/internal/topic"
	"github.com/faizan/kafka/pkg/metrics"
)

// Handler routes API requests to the appropriate handlers
type Handler struct {
	brokerID      int32
	host          string
	port          int32
	topicManager  *topic.Manager
	offsetManager *OffsetManager
	coordinator   *coordinator.Coordinator
	producerState *ProducerStateManager
	ctrl          *controller.Controller
	ctx           context.Context
	cancel        context.CancelFunc
}

// NewHandler creates a new broker request handler and starts all background services.
func NewHandler(brokerID int32, host string, port int32, dataDir string) *Handler {
	// Create context first so we can pass ctx.Done() to all background goroutines.
	ctx, cancel := context.WithCancel(context.Background())

	coord := coordinator.NewCoordinator()
	coord.StartSessionTimeoutChecker(ctx.Done())

	om, err := NewOffsetManager(dataDir)
	if err != nil {
		fmt.Printf("Warning: could not open offset WAL: %v — offsets will not persist\n", err)
		om = &OffsetManager{offsets: make(map[string]map[string]map[int32]CommittedOffset)}
	}

	ctrl := controller.NewController(30000) // 30s broker heartbeat timeout

	h := &Handler{
		brokerID:      brokerID,
		host:          host,
		port:          port,
		topicManager:  topic.NewManager(brokerID, dataDir),
		offsetManager: om,
		coordinator:   coord,
		producerState: NewProducerStateManager(),
		ctrl:          ctrl,
		ctx:           ctx,
		cancel:        cancel,
	}

	// D3: Register this broker with the controller, register leadership-change
	// callback, then start health checker. Order matters: callback must be set
	// before the health checker fires for the first time.
	ctrl.RegisterBroker(brokerID, host, int(port))
	ctrl.SetLeaderChangeHandler(h.handleLeaderAndIsr)
	ctrl.StartHealthChecker(ctx.Done())

	// D2: Start background ISR health checker — removes lagging replicas from ISR
	h.startISRHealthChecker()

	return h
}

// handleLeaderAndIsr is called by the controller (via a goroutine) whenever a
// partition gets a new leader after a broker failure. For a single-broker
// deployment the new leader is always this broker, so this is a no-op in
// practice; in a multi-broker deployment it would trigger a leadership transfer
// on the local partition object.
func (h *Handler) handleLeaderAndIsr(n controller.LeaderAndIsrNotification) {
	t, err := h.topicManager.GetTopic(n.Topic)
	if err != nil {
		return
	}
	p, err := t.GetPartition(n.PartitionID)
	if err != nil {
		return
	}
	p.TransferLeadership(n.NewLeaderID)
	fmt.Printf("LeaderAndIsr: %s-%d new leader=broker%d epoch=%d\n",
		n.Topic, n.PartitionID, n.NewLeaderID, n.LeaderEpoch)
}

// startISRHealthChecker periodically checks all partitions for lagging replicas
// and removes them from ISR if they haven't fetched within replicaMaxLagMs.
func (h *Handler) startISRHealthChecker() {
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				h.topicManager.ForEachPartition(func(_ string, p *topic.Partition) {
					p.CheckISRHealth()
				})
			case <-h.ctx.Done():
				return
			}
		}
	}()
}

// StartFollowerReplication starts a replica fetch loop for the given partition.
// Call this when the controller assigns this broker as a follower for a partition.
// leaderAddr is "host:port" of the partition leader.
func (h *Handler) StartFollowerReplication(topicName string, partitionID int32, leaderAddr string) error {
	t, err := h.topicManager.GetTopic(topicName)
	if err != nil {
		return fmt.Errorf("topic %s not found: %w", topicName, err)
	}
	p, err := t.GetPartition(partitionID)
	if err != nil {
		return fmt.Errorf("partition %d not found: %w", partitionID, err)
	}

	fetcher := replication.NewReplicaFetcher(h.brokerID, leaderAddr)
	fetcher.AddPartition(topicName, partitionID, p)

	go fetcher.Start(h.ctx)
	fmt.Printf("Started follower replication for %s-%d from leader %s\n",
		topicName, partitionID, leaderAddr)
	return nil
}

// HandleRequest routes a request to the appropriate handler
func (h *Handler) HandleRequest(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	switch header.APIKey {
	case api.ApiVersions:
		return h.handleApiVersions(header, body)
	case api.Metadata:
		return h.handleMetadata(header, body)
	case api.CreateTopics:
		return h.handleCreateTopics(header, body)
	case api.Produce:
		return h.handleProduce(header, body)
	case api.Fetch:
		return h.handleFetch(header, body)
	case api.ListOffsets:
		return h.handleListOffsets(header, body)
	case api.OffsetCommit:
		return h.handleOffsetCommit(header, body)
	case api.OffsetFetch:
		return h.handleOffsetFetch(header, body)
	case api.FindCoordinator:
		return h.handleFindCoordinator(header, body)
	case api.JoinGroup:
		return h.handleJoinGroup(header, body)
	case api.SyncGroup:
		return h.handleSyncGroup(header, body)
	case api.Heartbeat:
		return h.handleHeartbeat(header, body)
	case api.LeaveGroup:
		return h.handleLeaveGroup(header, body)
	default:
		return h.handleUnsupported(header)
	}
}

// handleApiVersions handles ApiVersions requests
func (h *Handler) handleApiVersions(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	_, err := api.DecodeApiVersionsRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding ApiVersions request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}
	
	response := api.NewApiVersionsResponse()
	
	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleMetadata handles Metadata requests
func (h *Handler) handleMetadata(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeMetadataRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding Metadata request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}
	
	// Get topic metadata from topic manager
	topicMetadata := h.topicManager.GetMetadata(req.Topics)
	
	response := &api.MetadataResponse{
		ThrottleTimeMs: 0,
		Brokers: []api.Broker{
			{
				NodeID: h.brokerID,
				Host:   h.host,
				Port:   h.port,
				Rack:   "",
			},
		},
		ClusterID:    "kafka-go-cluster",
		ControllerID: h.brokerID,
		Topics:       topicMetadata,
	}
	
	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleCreateTopics handles CreateTopics requests
func (h *Handler) handleCreateTopics(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeCreateTopicsRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding CreateTopics request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}
	
	results := make([]api.CreatableTopicResult, len(req.Topics))
	
	for i, topicReq := range req.Topics {
		result := api.CreatableTopicResult{
			Name:              topicReq.Name,
			NumPartitions:     topicReq.NumPartitions,
			ReplicationFactor: topicReq.ReplicationFactor,
		}
		
		// Validate
		if topicReq.NumPartitions <= 0 {
			result.ErrorCode = api.InvalidPartitions
			result.ErrorMessage = "Number of partitions must be positive"
		} else if topicReq.ReplicationFactor <= 0 {
			result.ErrorCode = api.InvalidReplicationFactor
			result.ErrorMessage = "Replication factor must be positive"
		} else if h.topicManager.TopicExists(topicReq.Name) {
			result.ErrorCode = api.TopicAlreadyExists
			result.ErrorMessage = fmt.Sprintf("Topic '%s' already exists", topicReq.Name)
		} else if !req.ValidateOnly {
			// Create the topic
			err := h.topicManager.CreateTopic(
				topicReq.Name,
				topicReq.NumPartitions,
				int32(topicReq.ReplicationFactor),
			)
			if err != nil {
				result.ErrorCode = api.InvalidRequest
				result.ErrorMessage = err.Error()
			} else {
				result.ErrorCode = api.None
				fmt.Printf("Created topic: %s with %d partitions\n", topicReq.Name, topicReq.NumPartitions)
				// D3: Register partition assignments with the controller
				for i := int32(0); i < topicReq.NumPartitions; i++ {
					h.ctrl.AssignPartition(topicReq.Name, i, h.brokerID, []int32{h.brokerID})
				}
			}
		} else {
			// Validate only, don't create
			result.ErrorCode = api.None
		}
		
		results[i] = result
	}
	
	response := &api.CreateTopicsResponse{
		ThrottleTimeMs: 0,
		Topics:         results,
	}
	
	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleUnsupported handles unsupported API requests
func (h *Handler) handleUnsupported(header *protocol.RequestHeader) []byte {
	fmt.Printf("Unsupported API key: %d\n", header.APIKey)
	return h.errorResponse(api.UnsupportedVersion)
}

// errorResponse creates a simple error response
func (h *Handler) errorResponse(code api.ErrorCode) []byte {
	encoder := protocol.NewEncoder()
	encoder.WriteInt16(int16(code))
	return encoder.Bytes()
}

// handleProduce handles Produce requests
func (h *Handler) handleProduce(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeProduceRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding Produce request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	response := &api.ProduceResponse{
		Responses:      make([]api.ProduceTopicResponse, 0),
		ThrottleTimeMs: 0,
	}

	// Process each topic
	for _, topicData := range req.TopicData {
		topicResp := api.ProduceTopicResponse{
			Name:              topicData.Name,
			PartitionResponses: make([]api.ProducePartitionResponse, 0),
		}

		// Get topic
		topic, err := h.topicManager.GetTopic(topicData.Name)
		if err != nil {
			// Topic doesn't exist
			for _, partData := range topicData.PartitionData {
				topicResp.PartitionResponses = append(topicResp.PartitionResponses,
					api.ProducePartitionResponse{
						Index:     partData.Index,
						ErrorCode: api.UnknownTopicOrPartition,
						BaseOffset: -1,
					})
			}
			response.Responses = append(response.Responses, topicResp)
			continue
		}

		// Process each partition
		for _, partData := range topicData.PartitionData {
			partition, err := topic.GetPartition(partData.Index)
			if err != nil {
				topicResp.PartitionResponses = append(topicResp.PartitionResponses,
					api.ProducePartitionResponse{
						Index:     partData.Index,
						ErrorCode: api.UnknownTopicOrPartition,
						BaseOffset: -1,
					})
				continue
			}

			// Check if we're the leader
			if !partition.IsLeader(h.brokerID) {
				topicResp.PartitionResponses = append(topicResp.PartitionResponses,
					api.ProducePartitionResponse{
						Index:     partData.Index,
						ErrorCode: api.NotLeaderForPartition,
						BaseOffset: -1,
					})
				continue
			}

			// Decode and append the record batch
			if len(partData.Records) > 0 {
				batch, err := storage.DecodeRecordBatch(partData.Records)
				if err != nil {
					fmt.Printf("Error decoding record batch: %v\n", err)
					topicResp.PartitionResponses = append(topicResp.PartitionResponses,
						api.ProducePartitionResponse{
							Index:      partData.Index,
							ErrorCode:  api.CorruptMessage,
							BaseOffset: -1,
						})
					continue
				}

				// A4: Enforce producer idempotency via sequence number check
				if errCode := h.producerState.CheckAndUpdate(
					batch.ProducerID, batch.ProducerEpoch,
					batch.BaseSequence, len(batch.Records),
				); errCode != api.None {
					topicResp.PartitionResponses = append(topicResp.PartitionResponses,
						api.ProducePartitionResponse{
							Index:      partData.Index,
							ErrorCode:  errCode,
							BaseOffset: -1,
						})
					continue
				}

				baseOffset, err := partition.Append(batch)
				if err != nil {
					fmt.Printf("Error appending to partition: %v\n", err)
					topicResp.PartitionResponses = append(topicResp.PartitionResponses,
						api.ProducePartitionResponse{
							Index:      partData.Index,
							ErrorCode:  api.KafkaStorageError,
							BaseOffset: -1,
						})
					continue
				}

				// B1: Update metrics
				metrics.MessagesInPerSec.Add(float64(len(batch.Records)))
				metrics.BytesInPerSec.Add(float64(len(partData.Records)))

				// acks=-1: wait until all ISR members have committed these records.
				// The HighWatermark advances in UpdateReplicaLEO() as followers fetch.
				// In single-broker mode (ISR=[leader]) this returns immediately since
				// partition.Append() already advances HW.
				if req.Acks == -1 {
					requiredHW := baseOffset + int64(len(batch.Records))
					timeout := time.Duration(req.TimeoutMs) * time.Millisecond
					if timeout <= 0 {
						timeout = 30 * time.Second
					}
					deadline := time.Now().Add(timeout)
					for time.Now().Before(deadline) && partition.HighWatermark() < requiredHW {
						time.Sleep(5 * time.Millisecond)
					}
					if partition.HighWatermark() < requiredHW {
						topicResp.PartitionResponses = append(topicResp.PartitionResponses,
							api.ProducePartitionResponse{
								Index:      partData.Index,
								ErrorCode:  api.NotEnoughReplicasAfterAppend,
								BaseOffset: -1,
							})
						continue
					}
				}

				topicResp.PartitionResponses = append(topicResp.PartitionResponses,
					api.ProducePartitionResponse{
						Index:           partData.Index,
						ErrorCode:       api.None,
						BaseOffset:      baseOffset,
						LogAppendTimeMs: batch.MaxTimestamp,
						LogStartOffset:  partition.LogStartOffset(),
					})
			}
		}

		response.Responses = append(response.Responses, topicResp)
	}

	// Handle acks=0 (don't send response)
	if req.Acks == 0 {
		return []byte{}
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleListOffsets handles ListOffsets requests
func (h *Handler) handleListOffsets(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeListOffsetsRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding ListOffsets request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	response := &api.ListOffsetsResponse{
		ThrottleTimeMs: 0,
		Topics:         make([]api.ListOffsetsTopicResponse, 0),
	}

	// Process each topic
	for _, topicReq := range req.Topics {
		topicResp := api.ListOffsetsTopicResponse{
			Name:       topicReq.Name,
			Partitions: make([]api.ListOffsetsPartitionResponse, 0),
		}

		topic, err := h.topicManager.GetTopic(topicReq.Name)
		if err != nil {
			// Topic doesn't exist
			for _, partReq := range topicReq.Partitions {
				topicResp.Partitions = append(topicResp.Partitions,
					api.ListOffsetsPartitionResponse{
						PartitionIndex: partReq.PartitionIndex,
						ErrorCode:      api.UnknownTopicOrPartition,
						Offset:         -1,
					})
			}
			response.Topics = append(response.Topics, topicResp)
			continue
		}

		// Process each partition
		for _, partReq := range topicReq.Partitions {
			partition, err := topic.GetPartition(partReq.PartitionIndex)
			if err != nil {
				topicResp.Partitions = append(topicResp.Partitions,
					api.ListOffsetsPartitionResponse{
						PartitionIndex: partReq.PartitionIndex,
						ErrorCode:      api.UnknownTopicOrPartition,
						Offset:         -1,
					})
				continue
			}

			var offset int64
			switch partReq.Timestamp {
			case -2: // Earliest
				offset = partition.LogStartOffset()
			case -1: // Latest
				offset = partition.HighWatermark()
			default:
				// Timestamp-based lookup (simplified - just return latest for now)
				offset = partition.HighWatermark()
			}

			topicResp.Partitions = append(topicResp.Partitions,
				api.ListOffsetsPartitionResponse{
					PartitionIndex: partReq.PartitionIndex,
					ErrorCode:      api.None,
					Timestamp:      partReq.Timestamp,
					Offset:         offset,
					LeaderEpoch:    0,
				})
		}

		response.Topics = append(response.Topics, topicResp)
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleFetch handles Fetch requests with long-polling (A3).
//
// Long-polling: if the consumer requests minBytes > 0 and no data is available
// yet, we block for up to maxWaitMs before returning an empty response.
// This eliminates busy-polling consumers that tight-loop against an empty topic.
func (h *Handler) handleFetch(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeFetchRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding Fetch request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	deadline := time.Now().Add(time.Duration(req.MaxWaitMs) * time.Millisecond)

	for {
		response, totalBytes := h.buildFetchResponse(req, header.APIVersion)

		// Return immediately if:
		//  - we have enough data (>= minBytes)
		//  - minBytes is 0 (caller wants immediate response regardless)
		//  - deadline has passed
		if totalBytes >= int(req.MinBytes) || req.MinBytes == 0 || !time.Now().Before(deadline) {
			encoder := protocol.NewEncoder()
			response.Encode(encoder, header.APIVersion)

			// B1: Update bytes-out metric
			metrics.BytesOutPerSec.Add(float64(totalBytes))

			return encoder.Bytes()
		}

		// Wait a short interval then retry — avoids busy-spinning
		remaining := time.Until(deadline)
		sleep := 10 * time.Millisecond
		if sleep > remaining {
			sleep = remaining
		}
		time.Sleep(sleep)
	}
}

// buildFetchResponse reads data for all requested partitions and returns the
// response along with the total record bytes read (used for long-polling decisions).
func (h *Handler) buildFetchResponse(req *api.FetchRequest, _ int16) (*api.FetchResponse, int) {
	response := &api.FetchResponse{
		ThrottleTimeMs: 0,
		Topics:         make([]api.FetchTopicResponse, 0),
	}
	totalBytes := 0

	for _, topicReq := range req.Topics {
		topicResp := api.FetchTopicResponse{
			Name:       topicReq.Name,
			Partitions: make([]api.FetchPartitionResponse, 0),
		}

		t, err := h.topicManager.GetTopic(topicReq.Name)
		if err != nil {
			for _, partReq := range topicReq.Partitions {
				topicResp.Partitions = append(topicResp.Partitions,
					api.FetchPartitionResponse{
						PartitionIndex: partReq.Partition,
						ErrorCode:      api.UnknownTopicOrPartition,
					})
			}
			response.Topics = append(response.Topics, topicResp)
			continue
		}

		for _, partReq := range topicReq.Partitions {
			partition, err := t.GetPartition(partReq.Partition)
			if err != nil {
				topicResp.Partitions = append(topicResp.Partitions,
					api.FetchPartitionResponse{
						PartitionIndex: partReq.Partition,
						ErrorCode:      api.UnknownTopicOrPartition,
					})
				continue
			}

			batches, err := partition.Read(partReq.FetchOffset, int(partReq.PartitionMaxBytes))
			if err != nil {
				topicResp.Partitions = append(topicResp.Partitions,
					api.FetchPartitionResponse{
						PartitionIndex: partReq.Partition,
						ErrorCode:      api.KafkaStorageError,
					})
				continue
			}

			var recordSet []byte
			for _, batch := range batches {
				encoded := batch.Encode()
				recordSet = append(recordSet, encoded...)
				totalBytes += len(encoded)
			}

			topicResp.Partitions = append(topicResp.Partitions,
				api.FetchPartitionResponse{
					PartitionIndex:   partReq.Partition,
					ErrorCode:        api.None,
					HighWatermark:    partition.HighWatermark(),
					LastStableOffset: partition.HighWatermark(),
					LogStartOffset:   partition.LogStartOffset(),
					RecordSet:        recordSet,
				})
		}

		response.Topics = append(response.Topics, topicResp)
	}

	return response, totalBytes
}

// handleOffsetCommit handles OffsetCommit requests
func (h *Handler) handleOffsetCommit(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeOffsetCommitRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding OffsetCommit request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	response := &api.OffsetCommitResponse{
		Topics: make([]api.OffsetCommitTopicResponse, 0),
	}

	// Process each topic
	for _, topicReq := range req.Topics {
		topicResp := api.OffsetCommitTopicResponse{
			Name:       topicReq.Name,
			Partitions: make([]api.OffsetCommitPartitionResponse, 0),
		}

		for _, partReq := range topicReq.Partitions {
			// Commit the offset
			h.offsetManager.CommitOffset(
				req.GroupID,
				topicReq.Name,
				partReq.PartitionIndex,
				partReq.Offset,
				partReq.Metadata,
			)

			topicResp.Partitions = append(topicResp.Partitions,
				api.OffsetCommitPartitionResponse{
					PartitionIndex: partReq.PartitionIndex,
					ErrorCode:      api.None,
				})
		}

		response.Topics = append(response.Topics, topicResp)
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleOffsetFetch handles OffsetFetch requests
func (h *Handler) handleOffsetFetch(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeOffsetFetchRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding OffsetFetch request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	response := &api.OffsetFetchResponse{
		Topics: make([]api.OffsetFetchTopicResponse, 0),
	}

	// If topics is nil, fetch all offsets for the group
	if req.Topics == nil {
		allOffsets := h.offsetManager.FetchAllOffsets(req.GroupID)
		for topic, partitions := range allOffsets {
			topicResp := api.OffsetFetchTopicResponse{
				Name:       topic,
				Partitions: make([]api.OffsetFetchPartitionResponse, 0),
			}

			for partition, committed := range partitions {
				topicResp.Partitions = append(topicResp.Partitions,
					api.OffsetFetchPartitionResponse{
						PartitionIndex: partition,
						Offset:         committed.Offset,
						Metadata:       committed.Metadata,
						ErrorCode:      api.None,
					})
			}

			response.Topics = append(response.Topics, topicResp)
		}
	} else {
		// Fetch specific topics/partitions
		for _, topicReq := range req.Topics {
			topicResp := api.OffsetFetchTopicResponse{
				Name:       topicReq.Name,
				Partitions: make([]api.OffsetFetchPartitionResponse, 0),
			}

			for _, partition := range topicReq.Partitions {
				offset, metadata, found := h.offsetManager.FetchOffset(
					req.GroupID,
					topicReq.Name,
					partition,
				)

				if !found {
					offset = -1
					metadata = ""
				}

				topicResp.Partitions = append(topicResp.Partitions,
					api.OffsetFetchPartitionResponse{
						PartitionIndex: partition,
						Offset:         offset,
						Metadata:       metadata,
						ErrorCode:      api.None,
					})
			}

			response.Topics = append(response.Topics, topicResp)
		}
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleFindCoordinator handles FindCoordinator requests
func (h *Handler) handleFindCoordinator(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	_, err := api.DecodeFindCoordinatorRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding FindCoordinator request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	// In single-node setup, we're always the coordinator
	response := &api.FindCoordinatorResponse{
		ErrorCode: api.None,
		NodeID:    h.brokerID,
		Host:      h.host,
		Port:      h.port,
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleJoinGroup handles JoinGroup requests
func (h *Handler) handleJoinGroup(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeJoinGroupRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding JoinGroup request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	group := h.coordinator.GetOrCreateGroup(req.GroupID)
	
	// Generate member ID if not provided
	memberID := req.MemberID
	if memberID == "" {
		memberID = fmt.Sprintf("consumer-%d-%d", h.brokerID, header.CorrelationID)
	}

	// Add member to group
	member := &coordinator.MemberMetadata{
		MemberID:         memberID,
		SessionTimeout:   time.Duration(req.SessionTimeoutMs) * time.Millisecond,
		RebalanceTimeout: time.Duration(req.RebalanceTimeoutMs) * time.Millisecond,
		LastHeartbeat:    time.Now(),
	}
	group.AddMember(memberID, member)

	// Transition to CompletingRebalance and record the leader/protocol under
	// the group's lock (avoids data race with concurrent reads).
	group.PrepareForSync(memberID, "range")

	// Read all response fields in a single atomic snapshot.
	generation, protocolName, leaderID, pendingMembers := group.JoinGroupInfo()

	response := &api.JoinGroupResponse{
		ErrorCode:    api.None,
		GenerationID: generation + 1,
		ProtocolName: protocolName,
		LeaderID:     leaderID,
		MemberID:     memberID,
		Members:      []api.JoinGroupMember{},
	}

	// If this is the leader, include all members
	if memberID == leaderID {
		for mID := range pendingMembers {
			response.Members = append(response.Members, api.JoinGroupMember{
				MemberID: mID,
				Metadata: []byte{},
			})
		}
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleSyncGroup handles SyncGroup requests
func (h *Handler) handleSyncGroup(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeSyncGroupRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding SyncGroup request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	group, err := h.coordinator.GetGroup(req.GroupID)
	if err != nil {
		response := &api.SyncGroupResponse{
			ErrorCode: api.InvalidGroupId,
		}
		encoder := protocol.NewEncoder()
		response.Encode(encoder, header.APIVersion)
		return encoder.Bytes()
	}

	// Complete rebalance
	group.CompleteRebalance()

	// Find assignment for this member
	var assignment []byte
	for _, assign := range req.Assignments {
		if assign.MemberID == req.MemberID {
			assignment = assign.Assignment
			break
		}
	}

	response := &api.SyncGroupResponse{
		ErrorCode:  api.None,
		Assignment: assignment,
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleHeartbeat handles Heartbeat requests
func (h *Handler) handleHeartbeat(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeHeartbeatRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding Heartbeat request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	group, err := h.coordinator.GetGroup(req.GroupID)
	if err != nil {
		response := &api.HeartbeatResponse{
			ErrorCode: api.InvalidGroupId,
		}
		encoder := protocol.NewEncoder()
		response.Encode(encoder, header.APIVersion)
		return encoder.Bytes()
	}

	// Update heartbeat
	err = group.UpdateHeartbeat(req.MemberID)
	if err != nil {
		response := &api.HeartbeatResponse{
			ErrorCode: api.UnknownMemberId,
		}
		encoder := protocol.NewEncoder()
		response.Encode(encoder, header.APIVersion)
		return encoder.Bytes()
	}

	// Check if generation matches
	if req.GenerationID != group.Generation {
		response := &api.HeartbeatResponse{
			ErrorCode: api.IllegalGeneration,
		}
		encoder := protocol.NewEncoder()
		response.Encode(encoder, header.APIVersion)
		return encoder.Bytes()
	}

	// Check if rebalance is needed
	if group.State != coordinator.Stable {
		response := &api.HeartbeatResponse{
			ErrorCode: api.RebalanceInProgress,
		}
		encoder := protocol.NewEncoder()
		response.Encode(encoder, header.APIVersion)
		return encoder.Bytes()
	}

	response := &api.HeartbeatResponse{
		ErrorCode: api.None,
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// handleLeaveGroup handles LeaveGroup requests
func (h *Handler) handleLeaveGroup(header *protocol.RequestHeader, body *protocol.Decoder) []byte {
	req, err := api.DecodeLeaveGroupRequest(body, header.APIVersion)
	if err != nil {
		fmt.Printf("Error decoding LeaveGroup request: %v\n", err)
		return h.errorResponse(api.InvalidRequest)
	}

	group, err := h.coordinator.GetGroup(req.GroupID)
	if err != nil {
		response := &api.LeaveGroupResponse{
			ErrorCode: api.InvalidGroupId,
		}
		encoder := protocol.NewEncoder()
		response.Encode(encoder, header.APIVersion)
		return encoder.Bytes()
	}

	// Remove member
	group.RemoveMember(req.MemberID)

	response := &api.LeaveGroupResponse{
		ErrorCode: api.None,
	}

	encoder := protocol.NewEncoder()
	response.Encode(encoder, header.APIVersion)
	return encoder.Bytes()
}

// Close stops all background goroutines and closes all managed resources.
func (h *Handler) Close() error {
	h.cancel() // stops ISR health checker, controller health checker, all replica fetchers
	if err := h.offsetManager.Close(); err != nil {
		fmt.Printf("Warning: error closing offset manager: %v\n", err)
	}
	return h.topicManager.Close()
}
