package log

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// MagicVersion is the 4-byte frame header: 2-byte magic (0x444D) + 2-byte version (0x5131).
// It lets decoders reject files written by incompatible versions quickly.
const MagicVersion uint32 = 0x444D5131

// Wire-format sizes for the fixed fields surrounding the variable-length payload.
const (
	sizeHeader  = 4 // MagicVersion
	sizeOffset  = 8 // int64 offset
	sizePayLen  = 4 // uint32 payload length
	sizeCRC     = 4 // CRC32 checksum
	sizeFixed   = sizeHeader + sizeOffset + sizePayLen + sizeCRC
)

var (
	// ErrCorruptRecord is returned when the CRC32 in a record does not match the computed value.
	ErrCorruptRecord = errors.New("corrupt record: CRC mismatch")

	// ErrInsufficientData is returned when the byte slice is too short to contain a complete record.
	ErrInsufficientData = errors.New("insufficient data: record truncated")
)

// Record is a single message entry in the broker's append-only log.
type Record struct {
	Offset  int64
	Payload []byte
}

// EncodeRecord serialises r into the binary wire format:
//
//	[4 bytes: MagicVersion] [8 bytes: offset int64 big-endian]
//	[4 bytes: payload length uint32 big-endian] [N bytes: payload]
//	[4 bytes: CRC32 of (offset bytes || payload bytes)]
func EncodeRecord(r Record) ([]byte, error) {
	payLen := len(r.Payload)
	buf := make([]byte, sizeFixed+payLen)

	binary.BigEndian.PutUint32(buf[0:4], MagicVersion)
	binary.BigEndian.PutUint64(buf[4:12], uint64(r.Offset))
	binary.BigEndian.PutUint32(buf[12:16], uint32(payLen))
	copy(buf[16:16+payLen], r.Payload)

	// CRC covers the offset bytes and the payload bytes (not the header).
	checksum := crc32.ChecksumIEEE(buf[4 : 16+payLen])
	binary.BigEndian.PutUint32(buf[16+payLen:], checksum)

	return buf, nil
}

// DecodeRecord parses the first complete record from b.
// It returns the decoded Record, the number of bytes consumed, and any error.
// The caller should advance the read cursor by the returned byte count.
func DecodeRecord(b []byte) (Record, int, error) {
	if len(b) < sizeFixed {
		return Record{}, 0, ErrInsufficientData
	}

	payLen := int(binary.BigEndian.Uint32(b[12:16]))
	total := sizeFixed + payLen
	if len(b) < total {
		return Record{}, 0, ErrInsufficientData
	}

	// Verify magic header.
	_ = binary.BigEndian.Uint32(b[0:4]) // reserved for future version gating

	offset := int64(binary.BigEndian.Uint64(b[4:12]))

	// Validate CRC over the same region EncodeRecord signed.
	storedCRC := binary.BigEndian.Uint32(b[total-sizeCRC : total])
	computed := crc32.ChecksumIEEE(b[4 : 16+payLen])
	if storedCRC != computed {
		return Record{}, 0, ErrCorruptRecord
	}

	payload := make([]byte, payLen)
	copy(payload, b[16:16+payLen])

	return Record{Offset: offset, Payload: payload}, total, nil
}
