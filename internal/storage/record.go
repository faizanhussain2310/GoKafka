package storage

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/faizan/kafka/internal/protocol"
)

// castagnoli is the CRC32C polynomial table required by the Kafka wire protocol.
// Kafka specifies CRC32C (Castagnoli) for RecordBatch checksums; using the IEEE
// polynomial produces silently-wrong CRCs that the official CLI tools reject.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// RecordBatch represents a batch of records in Kafka's magic byte 2 format
// This is the on-disk and on-wire format for records
type RecordBatch struct {
	BaseOffset           int64
	BatchLength          int32
	PartitionLeaderEpoch int32
	Magic                int8 // Must be 2
	CRC                  uint32
	Attributes           int16
	LastOffsetDelta      int32
	BaseTimestamp        int64
	MaxTimestamp         int64
	ProducerID           int64
	ProducerEpoch        int16
	BaseSequence         int32
	Records              []Record
}

// Record represents a single record within a RecordBatch
type Record struct {
	Length         int
	Attributes     int8
	TimestampDelta int64
	OffsetDelta    int32
	Key            []byte
	Value          []byte
	Headers        []Header
}

// Header represents a key-value header
type Header struct {
	Key   string
	Value []byte
}

// Compression types
const (
	CompressionNone   int16 = 0
	CompressionGZIP   int16 = 1
	CompressionSnappy int16 = 2
	CompressionLZ4    int16 = 3
	CompressionZSTD   int16 = 4
)

// Timestamp types
const (
	TimestampCreateTime int16 = 0
	TimestampLogAppendTime int16 = 1
)

// Magic byte
const MagicByte2 int8 = 2

// DecodeRecordBatch decodes a RecordBatch from bytes
func DecodeRecordBatch(data []byte) (*RecordBatch, error) {
	if len(data) < 61 { // Minimum batch header size
		return nil, fmt.Errorf("data too short for record batch")
	}

	d := protocol.NewDecoder(data)
	
	batch := &RecordBatch{}
	var err error
	
	batch.BaseOffset, err = d.ReadInt64()
	if err != nil {
		return nil, err
	}
	
	batch.BatchLength, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}
	
	batch.PartitionLeaderEpoch, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}
	
	batch.Magic, err = d.ReadInt8()
	if err != nil {
		return nil, err
	}
	
	if batch.Magic != MagicByte2 {
		return nil, fmt.Errorf("unsupported magic byte: %d", batch.Magic)
	}
	
	// Read CRC
	crcValue, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}
	batch.CRC = uint32(crcValue)
	
	// Calculate CRC from this point forward
	// CRC covers: attributes through end of batch = data[21 : 12 + batchLength]
	// batchLength counts from PLE onward, so end of batch in data[] = 12 + batchLength
	// crcStart = 21 (after baseOffset(8) + batchLength(4) + PLE(4) + magic(1) + crc(4))
	crcStart := 21
	crcEnd := 12 + int(batch.BatchLength) // end of batch in data[]
	crcData := data[crcStart:crcEnd]
	calculatedCRC := crc32.Checksum(crcData, castagnoli)
	
	if calculatedCRC != batch.CRC {
		return nil, fmt.Errorf("CRC mismatch: expected %d, got %d", batch.CRC, calculatedCRC)
	}
	
	batch.Attributes, err = d.ReadInt16()
	if err != nil {
		return nil, err
	}
	
	batch.LastOffsetDelta, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}
	
	batch.BaseTimestamp, err = d.ReadInt64()
	if err != nil {
		return nil, err
	}
	
	batch.MaxTimestamp, err = d.ReadInt64()
	if err != nil {
		return nil, err
	}
	
	batch.ProducerID, err = d.ReadInt64()
	if err != nil {
		return nil, err
	}
	
	batch.ProducerEpoch, err = d.ReadInt16()
	if err != nil {
		return nil, err
	}
	
	batch.BaseSequence, err = d.ReadInt32()
	if err != nil {
		return nil, err
	}
	
	recordCount, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}
	
	// Decode records — the records section may be compressed.
	compressionType := batch.Attributes & 0x07
	if compressionType != CompressionNone {
		// Consume all remaining bytes in the batch as the compressed payload.
		compressedPayload := d.ReadAllRemaining()

		var recordsDecoder *protocol.Decoder
		switch compressionType {
		case CompressionGZIP:
			r, err := gzip.NewReader(bytes.NewReader(compressedPayload))
			if err != nil {
				return nil, fmt.Errorf("failed to create gzip reader: %w", err)
			}
			decompressed, err := io.ReadAll(r)
			r.Close()
			if err != nil {
				return nil, fmt.Errorf("failed to decompress gzip payload: %w", err)
			}
			recordsDecoder = protocol.NewDecoder(decompressed)
		default:
			return nil, fmt.Errorf("unsupported compression type %d (only GZIP is supported)", compressionType)
		}

		// Clear compression bits in Attributes now that records are in plain form.
		batch.Attributes = batch.Attributes &^ 0x07

		batch.Records = make([]Record, recordCount)
		for i := int32(0); i < recordCount; i++ {
			record, err := decodeRecord(recordsDecoder)
			if err != nil {
				return nil, fmt.Errorf("failed to decode record %d: %w", i, err)
			}
			batch.Records[i] = *record
		}
	} else {
		batch.Records = make([]Record, recordCount)
		for i := int32(0); i < recordCount; i++ {
			record, err := decodeRecord(d)
			if err != nil {
				return nil, fmt.Errorf("failed to decode record %d: %w", i, err)
			}
			batch.Records[i] = *record
		}
	}
	
	return batch, nil
}

// decodeRecord decodes a single record
func decodeRecord(d *protocol.Decoder) (*Record, error) {
	record := &Record{}
	
	length, err := d.ReadVarint()
	if err != nil {
		return nil, err
	}
	record.Length = int(length)
	
	record.Attributes, err = d.ReadInt8()
	if err != nil {
		return nil, err
	}
	
	record.TimestampDelta, err = d.ReadVarlong()
	if err != nil {
		return nil, err
	}
	
	record.OffsetDelta, err = d.ReadVarint()
	if err != nil {
		return nil, err
	}
	
	// Key
	keyLen, err := d.ReadVarint()
	if err != nil {
		return nil, err
	}
	if keyLen == -1 {
		record.Key = nil
	} else {
		record.Key, err = d.ReadRawBytes(int(keyLen))
		if err != nil {
			return nil, err
		}
	}
	
	// Value
	valueLen, err := d.ReadVarint()
	if err != nil {
		return nil, err
	}
	if valueLen == -1 {
		record.Value = nil
	} else {
		record.Value, err = d.ReadRawBytes(int(valueLen))
		if err != nil {
			return nil, err
		}
	}
	
	// Headers
	headerCount, err := d.ReadVarint()
	if err != nil {
		return nil, err
	}
	
	record.Headers = make([]Header, headerCount)
	for i := int32(0); i < headerCount; i++ {
		keyLen, err := d.ReadVarint()
		if err != nil {
			return nil, err
		}
		key, err := d.ReadRawBytes(int(keyLen))
		if err != nil {
			return nil, err
		}
		
		valueLen, err := d.ReadVarint()
		if err != nil {
			return nil, err
		}
		value, err := d.ReadRawBytes(int(valueLen))
		if err != nil {
			return nil, err
		}
		
		record.Headers[i] = Header{
			Key:   string(key),
			Value: value,
		}
	}
	
	return record, nil
}

// EncodeRecordBatch encodes a RecordBatch to bytes
func (batch *RecordBatch) Encode() []byte {
	e := protocol.NewEncoder()
	
	// Write baseOffset
	e.WriteInt64(batch.BaseOffset)
	
	// We'll come back to write batchLength after we know the size
	batchLengthPos := len(e.Bytes())
	e.WriteInt32(0) // Placeholder
	
	e.WriteInt32(batch.PartitionLeaderEpoch)
	e.WriteInt8(MagicByte2)
	
	// Placeholder for CRC
	crcPos := len(e.Bytes())
	e.WriteInt32(0)
	
	// Mark where CRC calculation starts
	crcStartPos := len(e.Bytes())
	
	e.WriteInt16(batch.Attributes)
	e.WriteInt32(batch.LastOffsetDelta)
	e.WriteInt64(batch.BaseTimestamp)
	e.WriteInt64(batch.MaxTimestamp)
	e.WriteInt64(batch.ProducerID)
	e.WriteInt16(batch.ProducerEpoch)
	e.WriteInt32(batch.BaseSequence)
	e.WriteInt32(int32(len(batch.Records)))
	
	// Encode records
	for _, record := range batch.Records {
		encodeRecord(e, &record)
	}
	
	// Calculate and write CRC
	crcData := e.Bytes()[crcStartPos:]
	crcValue := crc32.Checksum(crcData, castagnoli)
	binary.BigEndian.PutUint32(e.Bytes()[crcPos:crcPos+4], crcValue)
	
	// Calculate and write batch length
	batchLength := int32(len(e.Bytes()) - batchLengthPos - 4)
	binary.BigEndian.PutUint32(e.Bytes()[batchLengthPos:batchLengthPos+4], uint32(batchLength))
	
	return e.Bytes()
}

// encodeRecord encodes a single record
func encodeRecord(e *protocol.Encoder, record *Record) {
	// We need to calculate the length first
	tempE := protocol.NewEncoder()
	tempE.WriteInt8(record.Attributes)
	tempE.WriteVarlong(record.TimestampDelta)
	tempE.WriteVarint(record.OffsetDelta)
	
	// Key
	if record.Key == nil {
		tempE.WriteVarint(-1)
	} else {
		tempE.WriteVarint(int32(len(record.Key)))
		tempE.WriteRawBytes(record.Key)
	}
	
	// Value
	if record.Value == nil {
		tempE.WriteVarint(-1)
	} else {
		tempE.WriteVarint(int32(len(record.Value)))
		tempE.WriteRawBytes(record.Value)
	}
	
	// Headers
	tempE.WriteVarint(int32(len(record.Headers)))
	for _, header := range record.Headers {
		tempE.WriteVarint(int32(len(header.Key)))
		tempE.WriteRawBytes([]byte(header.Key))
		tempE.WriteVarint(int32(len(header.Value)))
		tempE.WriteRawBytes(header.Value)
	}
	
	recordBytes := tempE.Bytes()
	
	// Write length then content
	e.WriteVarint(int32(len(recordBytes)))
	e.WriteRawBytes(recordBytes)
}

// GetCompressionType returns the compression type from attributes
func (batch *RecordBatch) GetCompressionType() int16 {
	return batch.Attributes & 0x07 // Lower 3 bits
}

// GetTimestampType returns the timestamp type from attributes
func (batch *RecordBatch) GetTimestampType() int16 {
	return (batch.Attributes >> 3) & 0x01 // Bit 3
}

// IsTransactional returns whether this batch is part of a transaction
func (batch *RecordBatch) IsTransactional() bool {
	return (batch.Attributes>>4)&0x01 == 1 // Bit 4
}

// IsControlBatch returns whether this is a control batch
func (batch *RecordBatch) IsControlBatch() bool {
	return (batch.Attributes>>5)&0x01 == 1 // Bit 5
}
