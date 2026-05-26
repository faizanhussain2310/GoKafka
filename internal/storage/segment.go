package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Segment represents a single log segment plus its offset and time indexes.
type Segment struct {
	baseOffset          int64
	logFile             *os.File
	index               *Index
	timeIndex           *TimeIndex
	size                int64
	createdAt           time.Time // used by retention policy to determine segment age
	bytesSinceLastIndex int64     // bytes written since the last index entry; resets on each index write
	mu                  sync.RWMutex
}

const (
	DefaultMaxSegmentBytes = 1024 * 1024 * 1024 // 1 GB
	DefaultMaxIndexBytes   = 10 * 1024 * 1024    // 10 MB
)

// NewSegment opens or creates a segment rooted at dir with the given baseOffset.
func NewSegment(dir string, baseOffset int64, maxSegmentBytes int64, maxIndexBytes int) (*Segment, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create directory: %w", err)
	}

	offsetStr := FormatOffsetFilename(baseOffset)
	logPath := filepath.Join(dir, offsetStr+".log")
	indexPath := filepath.Join(dir, offsetStr+".index")
	timeIndexPath := filepath.Join(dir, offsetStr+".timeindex")

	logFile, err := os.OpenFile(logPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file: %w", err)
	}

	stat, err := logFile.Stat()
	if err != nil {
		logFile.Close()
		return nil, fmt.Errorf("failed to stat log file: %w", err)
	}
	size := stat.Size()

	// For new segments record now precisely; for existing segments use the log
	// file's mtime as a proxy — accurate enough for retention policy decisions
	// without requiring a separate metadata sidecar file.
	var createdAt time.Time
	if size == 0 {
		createdAt = time.Now()
	} else {
		createdAt = stat.ModTime()
	}

	index, err := NewIndex(indexPath, baseOffset, maxIndexBytes)
	if err != nil {
		logFile.Close()
		return nil, fmt.Errorf("failed to create index: %w", err)
	}

	timeIndex, err := NewTimeIndex(timeIndexPath, baseOffset, maxIndexBytes)
	if err != nil {
		logFile.Close()
		index.Close()
		return nil, fmt.Errorf("failed to create time index: %w", err)
	}

	return &Segment{
		baseOffset: baseOffset,
		logFile:    logFile,
		index:      index,
		timeIndex:  timeIndex,
		size:       size,
		createdAt:  createdAt,
	}, nil
}

// CreatedAt returns when this segment was first created (or for segments loaded
// from disk, when the log file was last written to). Immutable after construction.
func (s *Segment) CreatedAt() time.Time {
	return s.createdAt
}

// Append writes a record batch to the segment.
func (s *Segment) Append(batch *RecordBatch) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if batch.BaseOffset == 0 {
		batch.BaseOffset = s.baseOffset
	}

	data := batch.Encode()
	position := s.size

	n, err := s.logFile.Write(data)
	if err != nil {
		return fmt.Errorf("failed to write to log: %w", err)
	}
	s.size += int64(n)
	s.bytesSinceLastIndex += int64(n)

	// Write one index entry for the first batch in the segment (position == 0)
	// or after every IndexInterval bytes of log data since the previous entry.
	// The old condition "position % IndexInterval == 0" almost never fired
	// because position is cumulative bytes, not per-interval bytes.
	if position == 0 || s.bytesSinceLastIndex >= IndexInterval {
		if err := s.index.Append(batch.BaseOffset, position); err != nil {
			return fmt.Errorf("failed to append to index: %w", err)
		}
		if err := s.timeIndex.Append(batch.MaxTimestamp, batch.BaseOffset); err != nil {
			return fmt.Errorf("failed to append to time index: %w", err)
		}
		s.bytesSinceLastIndex = 0
	}

	return nil
}

// Read returns record batches starting at or after startOffset, up to maxBytes.
//
// The sparse index may point to a file position slightly before startOffset;
// batches that end before startOffset are skipped here so callers always
// receive only relevant data.
func (s *Segment) Read(startOffset int64, maxBytes int) ([]*RecordBatch, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Index gives us the nearest file position at or before startOffset.
	position, err := s.index.Lookup(startOffset)
	if err != nil {
		return nil, fmt.Errorf("failed to lookup offset: %w", err)
	}

	var batches []*RecordBatch
	bytesRead := 0

	for bytesRead < maxBytes && position < s.size {
		header := make([]byte, 12) // baseOffset(8) + batchLength(4)
		n, err := s.logFile.ReadAt(header, position)
		if err != nil || n < 12 {
			break
		}

		batchLength := int64(binary.BigEndian.Uint32(header[8:12]))
		totalSize := 12 + batchLength

		if bytesRead+int(totalSize) > maxBytes {
			break
		}

		batchData := make([]byte, totalSize)
		n, err = s.logFile.ReadAt(batchData, position)
		if err != nil || n < int(totalSize) {
			break
		}

		batch, err := DecodeRecordBatch(batchData)
		if err != nil {
			return nil, fmt.Errorf("failed to decode batch: %w", err)
		}

		// Skip batches that are entirely before startOffset.
		// The index is sparse, so the first batch returned may predate startOffset.
		lastOffsetInBatch := batch.BaseOffset + int64(len(batch.Records)) - 1
		if lastOffsetInBatch >= startOffset {
			batches = append(batches, batch)
			bytesRead += int(totalSize)
		}

		position += totalSize
	}

	return batches, nil
}

// TruncateToOffset removes all records at or after offset by truncating the log
// file to an exact byte boundary and removing the corresponding index entries.
//
// Algorithm:
//  1. Use the sparse index to find a file position at or before offset.
//  2. Forward-scan batch headers to find the exact position where BaseOffset >= offset.
//  3. Truncate the log file at that byte boundary.
//  4. Truncate the offset index to remove entries at or after offset.
func (s *Segment) TruncateToOffset(offset int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Find the nearest file position at or before the target offset.
	startPos, err := s.index.Lookup(offset)
	if err != nil {
		startPos = 0
	}

	// Forward-scan to find the exact byte position of the first batch >= offset.
	truncateAt := s.size // default: nothing to truncate in this segment
	scanPos := startPos
	for scanPos < s.size {
		header := make([]byte, 12)
		n, err := s.logFile.ReadAt(header, scanPos)
		if err != nil || n < 12 {
			// Corrupt or unexpected EOF — truncate here to discard the partial batch.
			truncateAt = scanPos
			break
		}
		batchBaseOffset := int64(binary.BigEndian.Uint64(header[0:8]))
		batchLength := int64(binary.BigEndian.Uint32(header[8:12]))
		if batchBaseOffset >= offset {
			truncateAt = scanPos
			break
		}
		scanPos += 12 + batchLength
	}

	if err := s.logFile.Truncate(truncateAt); err != nil {
		return fmt.Errorf("failed to truncate log file: %w", err)
	}
	s.size = truncateAt

	return s.index.TruncateTo(offset)
}

// RecoverNextOffset forward-scans the segment log file and returns the next
// offset after the last fully written RecordBatch.
//
// Used on restart by Log.calculateNextOffset to determine where new writes
// should begin.  If the segment is empty or corrupt, returns baseOffset.
//
// Batch layout: baseOffset(8) + batchLength(4) + ... + recordCount(4 at byte 57)
// Total batch bytes on disk: 12 + batchLength.
func (s *Segment) RecoverNextOffset() (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.size == 0 {
		return s.baseOffset, nil
	}

	next := s.baseOffset
	pos := int64(0)
	for pos < s.size {
		// Read the 12-byte mini-header: baseOffset(8) + batchLength(4).
		hdr := make([]byte, 12)
		n, err := s.logFile.ReadAt(hdr, pos)
		if err != nil || n < 12 {
			break // partial or corrupt batch at end of segment
		}

		batchBaseOffset := int64(binary.BigEndian.Uint64(hdr[0:8]))
		batchLength := int64(binary.BigEndian.Uint32(hdr[8:12]))
		totalSize := 12 + batchLength

		// Reject batches that would extend past the end of the file.
		if pos+totalSize > s.size {
			break
		}

		// recordCount sits at byte offset 57 within the batch (fixed header layout).
		// Offsets: base(8)+len(4)+PLE(4)+magic(1)+crc(4)+attr(2)+lod(4)+bts(8)+mts(8)+pid(8)+pe(2)+bsq(4) = 57
		const recordCountOffset = 57
		if pos+recordCountOffset+4 <= s.size {
			rcBuf := make([]byte, 4)
			if n2, err2 := s.logFile.ReadAt(rcBuf, pos+recordCountOffset); err2 == nil && n2 == 4 {
				recordCount := int64(int32(binary.BigEndian.Uint32(rcBuf)))
				if recordCount > 0 {
					next = batchBaseOffset + recordCount
				}
			}
		}

		pos += totalSize
	}

	return next, nil
}

// Size returns the current byte size of the segment log file.
func (s *Segment) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

// BaseOffset returns the base offset of this segment.
func (s *Segment) BaseOffset() int64 {
	return s.baseOffset
}

// Close syncs and closes the log file and both index files.
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var errs []error
	if err := s.logFile.Sync(); err != nil {
		errs = append(errs, err)
	}
	if err := s.logFile.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := s.index.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := s.timeIndex.Close(); err != nil {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing segment: %v", errs)
	}
	return nil
}

// Sync flushes all pending writes to disk.
func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.logFile.Sync(); err != nil {
		return err
	}
	if err := s.index.Sync(); err != nil {
		return err
	}
	return s.timeIndex.Sync()
}

// Delete closes and removes all three segment files (.log, .index, .timeindex).
func (s *Segment) Delete() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.logFile.Close()
	s.index.Close()
	s.timeIndex.Close()

	dir := filepath.Dir(s.logFile.Name())
	offsetStr := FormatOffsetFilename(s.baseOffset)

	var errs []error
	for _, ext := range []string{".log", ".index", ".timeindex"} {
		p := filepath.Join(dir, offsetStr+ext)
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors deleting segment: %v", errs)
	}
	return nil
}
