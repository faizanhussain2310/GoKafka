package broker

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// CommittedOffset represents a committed offset with metadata
type CommittedOffset struct {
	Offset   int64
	Metadata string
}

// walEntry is the on-disk format for a single committed offset
type walEntry struct {
	GroupID   string `json:"g"`
	Topic     string `json:"t"`
	Partition int32  `json:"p"`
	Offset    int64  `json:"o"`
	Metadata  string `json:"m"`
}

// OffsetManager manages committed offsets for consumer groups.
// Offsets are durably written to an append-only WAL file so they survive restarts.
type OffsetManager struct {
	offsets map[string]map[string]map[int32]CommittedOffset // group -> topic -> partition -> offset
	walFile *os.File
	mu      sync.RWMutex
}

// NewOffsetManager creates a new offset manager and loads any previously persisted offsets.
func NewOffsetManager(dataDir string) (*OffsetManager, error) {
	walPath := filepath.Join(dataDir, "consumer-offsets.wal")

	om := &OffsetManager{
		offsets: make(map[string]map[string]map[int32]CommittedOffset),
	}

	// Replay existing WAL to restore committed offsets
	if err := om.replayWAL(walPath); err != nil {
		return nil, fmt.Errorf("failed to replay offset WAL: %w", err)
	}

	// Open WAL file for appending
	f, err := os.OpenFile(walPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open offset WAL: %w", err)
	}
	om.walFile = f

	return om, nil
}

// replayWAL replays the WAL file to reconstruct in-memory offset state.
// Uses bufio.Reader.ReadString instead of bufio.Scanner to avoid the 64 KB
// default token-size limit that Scanner imposes on each line.
func (om *OffsetManager) replayWAL(path string) error {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil // No WAL yet — fresh start
	}
	if err != nil {
		return err
	}
	defer f.Close()

	reader := bufio.NewReader(f)
	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			var entry walEntry
			if jsonErr := json.Unmarshal([]byte(trimmed), &entry); jsonErr == nil {
				om.applyEntry(entry)
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// applyEntry applies a WAL entry to in-memory state (called without lock during replay,
// called with lock held during normal operation)
func (om *OffsetManager) applyEntry(entry walEntry) {
	if om.offsets[entry.GroupID] == nil {
		om.offsets[entry.GroupID] = make(map[string]map[int32]CommittedOffset)
	}
	if om.offsets[entry.GroupID][entry.Topic] == nil {
		om.offsets[entry.GroupID][entry.Topic] = make(map[int32]CommittedOffset)
	}
	om.offsets[entry.GroupID][entry.Topic][entry.Partition] = CommittedOffset{
		Offset:   entry.Offset,
		Metadata: entry.Metadata,
	}
}

// CommitOffset commits an offset for a consumer group, persisting it to the WAL.
func (om *OffsetManager) CommitOffset(groupID, topic string, partition int32, offset int64, metadata string) {
	om.mu.Lock()
	defer om.mu.Unlock()

	entry := walEntry{
		GroupID:   groupID,
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Metadata:  metadata,
	}

	// Persist to WAL first (write-ahead)
	if om.walFile != nil {
		line, _ := json.Marshal(entry)
		line = append(line, '\n')
		om.walFile.Write(line) // Best-effort; in production you'd fsync
	}

	// Update in-memory state
	om.applyEntry(entry)
}

// FetchOffset fetches a committed offset for a consumer group partition.
func (om *OffsetManager) FetchOffset(groupID, topic string, partition int32) (int64, string, bool) {
	om.mu.RLock()
	defer om.mu.RUnlock()

	if group, ok := om.offsets[groupID]; ok {
		if topicOffsets, ok := group[topic]; ok {
			if committed, ok := topicOffsets[partition]; ok {
				return committed.Offset, committed.Metadata, true
			}
		}
	}

	return -1, "", false
}

// FetchAllOffsets fetches all committed offsets for a group.
func (om *OffsetManager) FetchAllOffsets(groupID string) map[string]map[int32]CommittedOffset {
	om.mu.RLock()
	defer om.mu.RUnlock()

	result := make(map[string]map[int32]CommittedOffset)
	if group, ok := om.offsets[groupID]; ok {
		for topic, partitions := range group {
			result[topic] = make(map[int32]CommittedOffset)
			for partition, offset := range partitions {
				result[topic][partition] = offset
			}
		}
	}

	return result
}

// Close flushes and closes the WAL file.
func (om *OffsetManager) Close() error {
	om.mu.Lock()
	defer om.mu.Unlock()
	if om.walFile != nil {
		return om.walFile.Close()
	}
	return nil
}
