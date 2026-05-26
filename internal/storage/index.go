package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Index provides offset-to-file-position mapping for a segment.
//
// On-disk format:
//
//	[8-byte count header: uint64 big-endian]
//	[entry0: relativeOffset:uint32 | filePosition:uint32]
//	[entry1: ...]
//	...
//	[padding zeros to maxBytes]
//
// The 8-byte count header stores how many valid entries follow.  This fixes
// the restart bug where a pre-allocated 10 MB file was mistaken for 1.3 M
// valid entries (10 MB / 8 = 1,310,720 entries), causing every Lookup to
// binary-search over mostly-zero garbage and always return position 0.
//
// MIGRATION NOTE: index files written before this header format was introduced
// must be deleted (clear the data directory) before using this version.
type Index struct {
	file       *os.File
	baseOffset int64
	maxEntries int
	entries    int
	mmap       []byte // reserved for future mmap optimisation; unused
	mu         sync.RWMutex
}

const (
	IndexEntrySize  = 8    // 4 bytes relativeOffset + 4 bytes filePosition
	IndexInterval   = 4096 // write one index entry every 4 KB of log data
	IndexHeaderSize = 8    // header stores entry count as uint64 big-endian
)

// NewIndex opens or creates the index file at path.
func NewIndex(path string, baseOffset int64, maxBytes int) (*Index, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open index file: %w", err)
	}

	// Pre-allocate to maxBytes (extends with zeros if smaller, no-op if same).
	if err := file.Truncate(int64(maxBytes)); err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to pre-allocate index file: %w", err)
	}

	// Data entries start after the header; compute max storable entries.
	maxEntries := (maxBytes - IndexHeaderSize) / IndexEntrySize

	index := &Index{
		file:       file,
		baseOffset: baseOffset,
		maxEntries: maxEntries,
		entries:    0,
	}

	// Read entry count from the 8-byte header.
	// A freshly pre-allocated file has all zeros → count = 0 (correct for new segment).
	// A cleanly closed file has the persisted count written by Close/TruncateTo.
	countBuf := make([]byte, IndexHeaderSize)
	if _, err := file.ReadAt(countBuf, 0); err == nil {
		count := int(binary.BigEndian.Uint64(countBuf))
		if count >= 0 && count <= maxEntries {
			index.entries = count
		}
		// If count is out of range (e.g. stale pre-header data), default to 0.
	}

	return index, nil
}

// Append adds an (offset → filePosition) mapping.
// The entry is written first; the count header is updated afterward so that a
// crash between the two leaves a conservative stale-low count rather than a
// stale-high count that would cause reads of zero-filled entries.
func (idx *Index) Append(offset int64, position int64) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if idx.entries >= idx.maxEntries {
		return fmt.Errorf("index is full")
	}

	relativeOffset := offset - idx.baseOffset
	if relativeOffset < 0 {
		return fmt.Errorf("offset %d is less than base offset %d", offset, idx.baseOffset)
	}

	entry := make([]byte, IndexEntrySize)
	binary.BigEndian.PutUint32(entry[0:4], uint32(relativeOffset))
	binary.BigEndian.PutUint32(entry[4:8], uint32(position))

	writePos := int64(IndexHeaderSize + idx.entries*IndexEntrySize)
	if _, err := idx.file.WriteAt(entry, writePos); err != nil {
		return fmt.Errorf("failed to write index entry: %w", err)
	}

	idx.entries++

	// Update count header after writing the entry.
	countBuf := make([]byte, IndexHeaderSize)
	binary.BigEndian.PutUint64(countBuf, uint64(idx.entries))
	if _, err := idx.file.WriteAt(countBuf, 0); err != nil {
		return fmt.Errorf("failed to update index count header: %w", err)
	}

	return nil
}

// Lookup returns the file position of the nearest indexed offset <= target.
// The caller must forward-scan the log from that position to find the exact
// offset, because the index is sparse (one entry per IndexInterval bytes).
func (idx *Index) Lookup(offset int64) (int64, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if idx.entries == 0 {
		return 0, nil
	}

	relativeOffset := offset - idx.baseOffset
	if relativeOffset < 0 {
		return 0, fmt.Errorf("offset %d is less than base offset %d", offset, idx.baseOffset)
	}

	// Binary search: largest indexed relativeOffset <= target.
	left, right := 0, idx.entries-1
	result := int64(0)

	for left <= right {
		mid := (left + right) / 2
		entry := make([]byte, IndexEntrySize)

		readPos := int64(IndexHeaderSize + mid*IndexEntrySize)
		if _, err := idx.file.ReadAt(entry, readPos); err != nil {
			return 0, fmt.Errorf("failed to read index entry at %d: %w", mid, err)
		}

		entryRelOff := int32(binary.BigEndian.Uint32(entry[0:4]))
		entryPos := int32(binary.BigEndian.Uint32(entry[4:8]))

		if int64(entryRelOff) <= relativeOffset {
			result = int64(entryPos)
			left = mid + 1
		} else {
			right = mid - 1
		}
	}

	return result, nil
}

// TruncateTo removes all index entries whose relativeOffset >= (offset - baseOffset).
// Uses binary search (O(log n)) rather than the previous linear scan (O(n)).
func (idx *Index) TruncateTo(offset int64) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	relativeOffset := offset - idx.baseOffset
	if relativeOffset < 0 {
		relativeOffset = 0
	}

	// Binary search: find the first entry index whose relativeOffset >= target.
	// All entries from that index onward are removed.
	left, right := 0, idx.entries
	for left < right {
		mid := (left + right) / 2
		entry := make([]byte, IndexEntrySize)
		readPos := int64(IndexHeaderSize + mid*IndexEntrySize)
		if _, err := idx.file.ReadAt(entry, readPos); err != nil {
			return fmt.Errorf("failed to read index entry at %d: %w", mid, err)
		}
		entryRelOff := int32(binary.BigEndian.Uint32(entry[0:4]))
		if int64(entryRelOff) < relativeOffset {
			left = mid + 1
		} else {
			right = mid
		}
	}
	newEntries := left

	// Persist the new count.
	countBuf := make([]byte, IndexHeaderSize)
	binary.BigEndian.PutUint64(countBuf, uint64(newEntries))
	if _, err := idx.file.WriteAt(countBuf, 0); err != nil {
		return fmt.Errorf("failed to update index count header: %w", err)
	}

	idx.entries = newEntries
	newSize := int64(IndexHeaderSize + newEntries*IndexEntrySize)
	return idx.file.Truncate(newSize)
}

// Close persists the count header, truncates to actual used size, and closes the file.
// On the next open, NewIndex will pre-allocate back to maxBytes.
func (idx *Index) Close() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	countBuf := make([]byte, IndexHeaderSize)
	binary.BigEndian.PutUint64(countBuf, uint64(idx.entries))
	if _, err := idx.file.WriteAt(countBuf, 0); err != nil {
		return err
	}

	actualSize := int64(IndexHeaderSize + idx.entries*IndexEntrySize)
	if err := idx.file.Truncate(actualSize); err != nil {
		return err
	}

	return idx.file.Close()
}

// Sync flushes writes to disk.
func (idx *Index) Sync() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.file.Sync()
}

// ---------------------------------------------------------------------------
// TimeIndex
// ---------------------------------------------------------------------------

// TimeIndex provides timestamp-to-offset mapping for a segment.
//
// On-disk format:
//
//	[8-byte count header: uint64 big-endian]
//	[entry0: timestamp:int64 | relativeOffset:uint32]  (12 bytes each)
//	...
type TimeIndex struct {
	file       *os.File
	baseOffset int64
	maxEntries int
	entries    int
	mu         sync.RWMutex
}

const (
	TimeIndexEntrySize  = 12 // 8 bytes timestamp + 4 bytes relativeOffset
	TimeIndexHeaderSize = 8  // header stores entry count as uint64 big-endian
)

// NewTimeIndex opens or creates the time index file at path.
func NewTimeIndex(path string, baseOffset int64, maxBytes int) (*TimeIndex, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open time index file: %w", err)
	}

	if err := file.Truncate(int64(maxBytes)); err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to pre-allocate time index file: %w", err)
	}

	maxEntries := (maxBytes - TimeIndexHeaderSize) / TimeIndexEntrySize

	tidx := &TimeIndex{
		file:       file,
		baseOffset: baseOffset,
		maxEntries: maxEntries,
		entries:    0,
	}

	countBuf := make([]byte, TimeIndexHeaderSize)
	if _, err := file.ReadAt(countBuf, 0); err == nil {
		count := int(binary.BigEndian.Uint64(countBuf))
		if count >= 0 && count <= maxEntries {
			tidx.entries = count
		}
	}

	return tidx, nil
}

// Append adds a (timestamp → offset) mapping.
func (tidx *TimeIndex) Append(timestamp int64, offset int64) error {
	tidx.mu.Lock()
	defer tidx.mu.Unlock()

	relativeOffset := offset - tidx.baseOffset

	entry := make([]byte, TimeIndexEntrySize)
	binary.BigEndian.PutUint64(entry[0:8], uint64(timestamp))
	binary.BigEndian.PutUint32(entry[8:12], uint32(relativeOffset))

	writePos := int64(TimeIndexHeaderSize + tidx.entries*TimeIndexEntrySize)
	if _, err := tidx.file.WriteAt(entry, writePos); err != nil {
		return fmt.Errorf("failed to write time index entry: %w", err)
	}

	tidx.entries++

	countBuf := make([]byte, TimeIndexHeaderSize)
	binary.BigEndian.PutUint64(countBuf, uint64(tidx.entries))
	if _, err := tidx.file.WriteAt(countBuf, 0); err != nil {
		return fmt.Errorf("failed to update time index count header: %w", err)
	}

	return nil
}

// Lookup returns the offset for a given timestamp (largest ts <= target).
func (tidx *TimeIndex) Lookup(timestamp int64) (int64, error) {
	tidx.mu.RLock()
	defer tidx.mu.RUnlock()

	if tidx.entries == 0 {
		return tidx.baseOffset, nil
	}

	left, right := 0, tidx.entries-1
	result := tidx.baseOffset

	for left <= right {
		mid := (left + right) / 2
		entry := make([]byte, TimeIndexEntrySize)

		readPos := int64(TimeIndexHeaderSize + mid*TimeIndexEntrySize)
		if _, err := tidx.file.ReadAt(entry, readPos); err != nil {
			return 0, fmt.Errorf("failed to read time index entry at %d: %w", mid, err)
		}

		entryTimestamp := int64(binary.BigEndian.Uint64(entry[0:8]))
		entryRelOff := int32(binary.BigEndian.Uint32(entry[8:12]))

		if entryTimestamp <= timestamp {
			result = tidx.baseOffset + int64(entryRelOff)
			left = mid + 1
		} else {
			right = mid - 1
		}
	}

	return result, nil
}

// TruncateTo removes all time index entries whose relativeOffset >= (offset - baseOffset).
// The time index is searched by relativeOffset (not timestamp), so a linear scan is used.
func (tidx *TimeIndex) TruncateTo(offset int64) error {
	tidx.mu.Lock()
	defer tidx.mu.Unlock()

	relativeOffset := offset - tidx.baseOffset
	if relativeOffset < 0 {
		relativeOffset = 0
	}

	newEntries := 0
	for i := 0; i < tidx.entries; i++ {
		entry := make([]byte, TimeIndexEntrySize)
		readPos := int64(TimeIndexHeaderSize + i*TimeIndexEntrySize)
		if _, err := tidx.file.ReadAt(entry, readPos); err != nil {
			return fmt.Errorf("failed to read time index entry at %d: %w", i, err)
		}
		entryRelOff := int32(binary.BigEndian.Uint32(entry[8:12]))
		if int64(entryRelOff) >= relativeOffset {
			break
		}
		newEntries++
	}

	countBuf := make([]byte, TimeIndexHeaderSize)
	binary.BigEndian.PutUint64(countBuf, uint64(newEntries))
	if _, err := tidx.file.WriteAt(countBuf, 0); err != nil {
		return err
	}

	tidx.entries = newEntries
	newSize := int64(TimeIndexHeaderSize + newEntries*TimeIndexEntrySize)
	return tidx.file.Truncate(newSize)
}

// Close persists the count header, truncates to actual size, and closes the file.
func (tidx *TimeIndex) Close() error {
	tidx.mu.Lock()
	defer tidx.mu.Unlock()

	countBuf := make([]byte, TimeIndexHeaderSize)
	binary.BigEndian.PutUint64(countBuf, uint64(tidx.entries))
	if _, err := tidx.file.WriteAt(countBuf, 0); err != nil {
		return err
	}

	actualSize := int64(TimeIndexHeaderSize + tidx.entries*TimeIndexEntrySize)
	if err := tidx.file.Truncate(actualSize); err != nil {
		return err
	}

	return tidx.file.Close()
}

// Sync flushes writes to disk.
func (tidx *TimeIndex) Sync() error {
	tidx.mu.Lock()
	defer tidx.mu.Unlock()
	return tidx.file.Sync()
}

// ---------------------------------------------------------------------------
// Filename helpers
// ---------------------------------------------------------------------------

// FormatOffsetFilename returns a zero-padded 20-digit filename stem.
func FormatOffsetFilename(offset int64) string {
	return fmt.Sprintf("%020d", offset)
}

// ParseOffsetFilename extracts the base offset from a segment filename.
func ParseOffsetFilename(name string) (int64, error) {
	var offset int64
	_, err := fmt.Sscanf(filepath.Base(name), "%020d", &offset)
	return offset, err
}
