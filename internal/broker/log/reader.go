package log

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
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
	// Seek to the nearest indexed position at or before fromOffset.
	startByte, _ := r.index.Lookup(fromOffset)

	// Stream records from startByte using a buffered reader so we never load
	// the entire remaining segment (up to 64 MB) into memory at once.
	// io.NewSectionReader uses ReadAt underneath, which is safe for concurrent
	// ReadFrom calls on the same file handle.
	sr := io.NewSectionReader(r.file, startByte, math.MaxInt64)
	br := bufio.NewReaderSize(sr, 64*1024)

	found := false
	var msgs []models.Message

	for len(msgs) < maxCount {
		rec, err := DecodeRecordFrom(br)
		if err != nil {
			if errors.Is(err, ErrInsufficientData) {
				break // clean end of records or truncated tail
			}
			return nil, fmt.Errorf("read segment record: %w", err)
		}

		// Passed fromOffset without finding it — the offset doesn't exist.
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
