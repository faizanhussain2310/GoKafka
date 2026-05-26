package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Log manages a sequence of segments for a single partition.
type Log struct {
	dir             string
	segments        []*Segment
	activeSegment   *Segment
	maxSegmentBytes int64
	maxIndexBytes   int
	retentionMs     int64 // -1 = infinite
	retentionBytes  int64 // -1 = infinite
	nextOffset      int64
	mu              sync.RWMutex
	stopC           chan struct{} // closed by Close to stop retentionLoop
	doneC           chan struct{} // closed by retentionLoop when it exits
}

// LogConfig contains configuration for a log.
type LogConfig struct {
	MaxSegmentBytes int64
	MaxIndexBytes   int
	RetentionMs     int64
	RetentionBytes  int64
}

// DefaultLogConfig returns sensible defaults matching Kafka's out-of-the-box config.
func DefaultLogConfig() LogConfig {
	return LogConfig{
		MaxSegmentBytes: DefaultMaxSegmentBytes,
		MaxIndexBytes:   DefaultMaxIndexBytes,
		RetentionMs:     7 * 24 * 60 * 60 * 1000, // 7 days
		RetentionBytes:  -1,                       // infinite
	}
}

// NewLog creates a new log or opens an existing one from dir.
func NewLog(dir string, config LogConfig) (*Log, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create log directory: %w", err)
	}

	l := &Log{
		dir:             dir,
		segments:        []*Segment{},
		maxSegmentBytes: config.MaxSegmentBytes,
		maxIndexBytes:   config.MaxIndexBytes,
		retentionMs:     config.RetentionMs,
		retentionBytes:  config.RetentionBytes,
		stopC:           make(chan struct{}),
		doneC:           make(chan struct{}),
	}

	if err := l.loadSegments(); err != nil {
		return nil, fmt.Errorf("failed to load segments: %w", err)
	}

	if len(l.segments) == 0 {
		if err := l.createSegment(0); err != nil {
			return nil, fmt.Errorf("failed to create initial segment: %w", err)
		}
	}

	l.activeSegment = l.segments[len(l.segments)-1]
	l.calculateNextOffset()

	// Start background retention goroutine.
	go l.retentionLoop()

	return l, nil
}

// retentionLoop calls CleanupOldSegments every 5 minutes until Close is called.
// It owns doneC: closing it signals that the goroutine has fully exited.
func (l *Log) retentionLoop() {
	defer close(l.doneC)
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := l.CleanupOldSegments(); err != nil {
				fmt.Printf("storage: retention cleanup error: %v\n", err)
			}
		case <-l.stopC:
			return
		}
	}
}

// loadSegments loads all existing segments from the log directory.
func (l *Log) loadSegments() error {
	files, err := os.ReadDir(l.dir)
	if err != nil {
		return err
	}

	var offsets []int64
	for _, file := range files {
		if filepath.Ext(file.Name()) == ".log" {
			offset, err := ParseOffsetFilename(file.Name())
			if err != nil {
				continue
			}
			offsets = append(offsets, offset)
		}
	}

	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })

	for _, offset := range offsets {
		segment, err := NewSegment(l.dir, offset, l.maxSegmentBytes, l.maxIndexBytes)
		if err != nil {
			return fmt.Errorf("failed to load segment %d: %w", offset, err)
		}
		l.segments = append(l.segments, segment)
	}

	return nil
}

// createSegment opens a new segment with the given base offset and appends it.
func (l *Log) createSegment(baseOffset int64) error {
	segment, err := NewSegment(l.dir, baseOffset, l.maxSegmentBytes, l.maxIndexBytes)
	if err != nil {
		return err
	}
	l.segments = append(l.segments, segment)
	return nil
}

// calculateNextOffset sets l.nextOffset by forward-scanning the last segment.
//
// The previous implementation simply set nextOffset = lastSegment.BaseOffset(),
// which caused writes after a restart to overwrite existing records (the first
// new batch would be given the same BaseOffset as the segment's first batch).
//
// The correct approach scans the last segment's log file to find the actual
// last written offset.  Segment.RecoverNextOffset does this in O(n) where n
// is the number of batches in the last segment.
func (l *Log) calculateNextOffset() {
	if len(l.segments) == 0 {
		l.nextOffset = 0
		return
	}
	last := l.segments[len(l.segments)-1]
	next, err := last.RecoverNextOffset()
	if err != nil {
		// Unreadable — fall back to base offset (segment may be corrupt).
		l.nextOffset = last.BaseOffset()
		return
	}
	l.nextOffset = next
}

// Append appends a record batch to the active segment, rolling to a new segment
// if the active one has reached maxSegmentBytes.
func (l *Log) Append(batch *RecordBatch) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if batch.BaseOffset == 0 {
		batch.BaseOffset = l.nextOffset
	}

	// Roll the segment before writing so the size check is a pre-write guard.
	// The last segment can exceed maxSegmentBytes by one batch (soft limit).
	if l.activeSegment.Size() >= l.maxSegmentBytes {
		if err := l.activeSegment.Sync(); err != nil {
			return 0, fmt.Errorf("failed to sync segment: %w", err)
		}
		if err := l.createSegment(l.nextOffset); err != nil {
			return 0, fmt.Errorf("failed to create new segment: %w", err)
		}
		l.activeSegment = l.segments[len(l.segments)-1]
	}

	if err := l.activeSegment.Append(batch); err != nil {
		return 0, fmt.Errorf("failed to append to segment: %w", err)
	}

	baseOffset := batch.BaseOffset
	l.nextOffset = baseOffset + int64(len(batch.Records))
	return baseOffset, nil
}

// Read returns record batches starting at startOffset, up to maxBytes total.
func (l *Log) Read(startOffset int64, maxBytes int) ([]*RecordBatch, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	segmentIdx := l.findSegment(startOffset)
	if segmentIdx == -1 {
		return nil, fmt.Errorf("offset %d not found", startOffset)
	}

	var allBatches []*RecordBatch
	bytesRead := 0

	for i := segmentIdx; i < len(l.segments) && bytesRead < maxBytes; i++ {
		batches, err := l.segments[i].Read(startOffset, maxBytes-bytesRead)
		if err != nil {
			return nil, fmt.Errorf("failed to read from segment: %w", err)
		}
		for _, batch := range batches {
			allBatches = append(allBatches, batch)
			bytesRead += len(batch.Encode())
		}
	}

	return allBatches, nil
}

// findSegment returns the index of the segment whose BaseOffset is the largest
// value <= offset (binary search). Returns -1 if no such segment exists.
func (l *Log) findSegment(offset int64) int {
	left, right := 0, len(l.segments)-1
	result := -1

	for left <= right {
		mid := (left + right) / 2
		if l.segments[mid].BaseOffset() <= offset {
			result = mid
			left = mid + 1
		} else {
			right = mid - 1
		}
	}

	return result
}

// LEO (Log End Offset) returns the offset of the next record to be written.
// This is what Kafka calls the LEO.  The committed HighWatermark is tracked
// separately in Partition.highWatermark; it advances only once all ISR members
// confirm they have replicated up to this offset.
func (l *Log) LEO() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.nextOffset
}

// LogStartOffset returns the base offset of the earliest segment.
func (l *Log) LogStartOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.segments) == 0 {
		return 0
	}
	return l.segments[0].BaseOffset()
}

// Sync flushes all pending writes on the active segment to disk.
func (l *Log) Sync() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.activeSegment != nil {
		return l.activeSegment.Sync()
	}
	return nil
}

// Close stops the background retention goroutine then closes all segments.
// Stopping the goroutine before acquiring l.mu avoids a deadlock where
// retentionLoop holds l.mu (inside CleanupOldSegments) while Close waits.
func (l *Log) Close() error {
	close(l.stopC) // signal retentionLoop to exit
	<-l.doneC      // wait until it has fully exited

	l.mu.Lock()
	defer l.mu.Unlock()

	var errs []error
	for _, segment := range l.segments {
		if err := segment.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing log: %v", errs)
	}
	return nil
}

// CleanupOldSegments removes segments that violate the retention policy.
// The active (last) segment is never deleted.
//
// Fixes two bugs in the original:
//  1. Time-based retention previously compared segment.BaseOffset() (a small
//     integer, e.g. 100) against time.Now().UnixMilli() (≈ 1.7 trillion), so
//     every segment was always considered expired.  Now uses segment.CreatedAt().
//  2. This function was never called from anywhere.  It is now invoked
//     periodically by retentionLoop.
func (l *Log) CleanupOldSegments() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.segments) <= 1 {
		return nil
	}

	var toDelete []*Segment

	// Time-based retention.
	if l.retentionMs > 0 {
		cutoff := time.Now().Add(-time.Duration(l.retentionMs) * time.Millisecond)
		for i := 0; i < len(l.segments)-1; i++ {
			if l.segments[i].CreatedAt().Before(cutoff) {
				toDelete = append(toDelete, l.segments[i])
			}
		}
	}

	// Size-based retention.
	if l.retentionBytes > 0 {
		totalSize := int64(0)
		for _, seg := range l.segments {
			totalSize += seg.Size()
		}
		for i := 0; i < len(l.segments)-1 && totalSize > l.retentionBytes; i++ {
			toDelete = append(toDelete, l.segments[i])
			totalSize -= l.segments[i].Size()
		}
	}

	for _, seg := range toDelete {
		if err := seg.Delete(); err != nil {
			return fmt.Errorf("failed to delete segment: %w", err)
		}
	}

	if len(toDelete) > 0 {
		deleteSet := make(map[*Segment]bool, len(toDelete))
		for _, seg := range toDelete {
			deleteSet[seg] = true
		}
		newSegments := l.segments[:0]
		for _, seg := range l.segments {
			if !deleteSet[seg] {
				newSegments = append(newSegments, seg)
			}
		}
		l.segments = newSegments
	}

	return nil
}

// Truncate removes all records at or after offset.
// Segments entirely after the found segment are deleted; the containing segment
// is truncated to an exact byte boundary via Segment.TruncateToOffset so no
// data before offset is lost.
func (l *Log) Truncate(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	segmentIdx := l.findSegment(offset)
	if segmentIdx == -1 {
		return fmt.Errorf("offset %d not found", offset)
	}

	// Delete segments strictly after the found segment.
	for i := segmentIdx + 1; i < len(l.segments); i++ {
		if err := l.segments[i].Delete(); err != nil {
			return err
		}
	}
	l.segments = l.segments[:segmentIdx+1]

	// Truncate within the found segment to the exact byte boundary.
	if err := l.segments[segmentIdx].TruncateToOffset(offset); err != nil {
		return err
	}

	l.activeSegment = l.segments[len(l.segments)-1]
	l.nextOffset = offset
	return nil
}

// GetSegmentCount returns the number of segments (test helper).
func (l *Log) GetSegmentCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.segments)
}

// GetTotalSize returns the total byte size of all segments (test helper).
func (l *Log) GetTotalSize() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	total := int64(0)
	for _, seg := range l.segments {
		total += seg.Size()
	}
	return total
}
