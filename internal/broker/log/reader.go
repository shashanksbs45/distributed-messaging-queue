package log

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// ErrOffsetOutOfRange is returned when the requested fromOffset is beyond
// the last record stored in the segment.
var ErrOffsetOutOfRange = errors.New("offset out of range")

// SegmentReader reads records from a single segment file by offset range.
type SegmentReader interface {
	// ReadFrom seeks to the approximate position of fromOffset using the index,
	// scans forward until that offset is found, then returns up to maxCount
	// consecutive messages starting at fromOffset.
	ReadFrom(ctx context.Context, fromOffset int64, maxCount int) ([]models.Message, error)
	Close() error
}

// segmentReader is the concrete implementation of SegmentReader.
type segmentReader struct {
	file  *os.File
	index *offsetIndex
}

// NewSegmentReader returns a SegmentReader backed by f and idx.
// It does not take ownership of f; callers must call Close when done.
func NewSegmentReader(f *os.File, idx *offsetIndex) SegmentReader {
	return &segmentReader{file: f, index: idx}
}

// ReadFrom implements SegmentReader.
func (r *segmentReader) ReadFrom(_ context.Context, fromOffset int64, maxCount int) ([]models.Message, error) {
	info, err := r.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat segment: %w", err)
	}
	fileSize := info.Size()
	if fileSize == 0 {
		return nil, ErrOffsetOutOfRange
	}

	// Seek to the nearest indexed position at or before fromOffset.
	startByte, _ := r.index.Lookup(fromOffset)

	remaining := fileSize - startByte
	if remaining <= 0 {
		return nil, ErrOffsetOutOfRange
	}

	buf := make([]byte, remaining)
	if _, err := r.file.ReadAt(buf, startByte); err != nil {
		return nil, fmt.Errorf("read segment: %w", err)
	}

	pos := 0
	found := false
	var msgs []models.Message

	for pos < len(buf) && len(msgs) < maxCount {
		rec, consumed, err := DecodeRecord(buf[pos:])
		if err != nil {
			break
		}

		// If we have passed fromOffset without a match, the offset doesn't exist.
		if !found && rec.Offset > fromOffset {
			return nil, ErrOffsetOutOfRange
		}

		if rec.Offset == fromOffset {
			found = true
		}

		if found {
			msgs = append(msgs, models.Message{
				Offset:  rec.Offset,
				Payload: rec.Payload,
			})
		}

		pos += consumed
	}

	if !found {
		return nil, ErrOffsetOutOfRange
	}

	return msgs, nil
}

// Close closes the underlying file.
func (r *segmentReader) Close() error {
	return r.file.Close()
}
