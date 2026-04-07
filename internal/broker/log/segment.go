package log

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// SegmentWriter is the write-side interface for a single log segment file.
// One segment covers a contiguous run of offsets starting at BaseOffset.
// The caller (partition log) is responsible for opening a new segment once
// Size() >= the configured LogSegmentMaxBytes threshold.
type SegmentWriter interface {
	// Append encodes payload as a Record and writes it to the segment.
	// It returns the offset assigned to the record.
	Append(ctx context.Context, payload []byte) (offset int64, err error)

	// Sync flushes the segment file to durable storage.
	Sync() error

	// Close flushes and closes the underlying file.
	Close() error

	// BaseOffset is the offset of the first record in this segment.
	BaseOffset() int64

	// NextOffset is the offset that will be assigned to the next Append call.
	NextOffset() int64

	// Size returns the current file size in bytes.
	Size() int64
}

// segmentFileName returns the canonical name for a segment file.
// Format: segment_{baseOffset:020d}.log
func segmentFileName(baseOffset int64) string {
	return fmt.Sprintf("segment_%020d.log", baseOffset)
}

// segment is the on-disk implementation of SegmentWriter.
type segment struct {
	mu         sync.Mutex
	file       *os.File
	baseOffset int64
	nextOffset int64
	size       int64
	syncMode   string // "sync" | "async"
}

// OpenSegment opens (or creates) the segment file for the given partition and base offset.
// dataDir/queueName/partition_N/segment_{baseOffset:020d}.log
//
// If the file already exists its current size is used to initialise the size field;
// the caller is responsible for scanning existing records to recover nextOffset if needed.
func OpenSegment(dataDir, queueName string, partition int, baseOffset int64, syncMode string) (*segment, error) {
	dir := filepath.Join(dataDir, queueName, fmt.Sprintf("partition_%d", partition))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create segment dir %s: %w", dir, err)
	}

	path := filepath.Join(dir, segmentFileName(baseOffset))
	// O_CREATE|O_APPEND ensures all writes land at the end of the file even
	// if multiple goroutines somehow race; the mutex is the primary guard.
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open segment file %s: %w", path, err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat segment file %s: %w", path, err)
	}

	// Recover nextOffset by scanning existing records so the offset sequence
	// is correct even when reopening a partially-written segment.
	nextOffset, err := scanRecordCount(f, baseOffset, info.Size())
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("scan segment %s: %w", path, err)
	}

	return &segment{
		file:       f,
		baseOffset: baseOffset,
		nextOffset: nextOffset,
		size:       info.Size(),
		syncMode:   syncMode,
	}, nil
}

// scanRecordCount reads the file from the beginning and counts complete records,
// returning baseOffset + recordCount as the recovered nextOffset.
func scanRecordCount(f *os.File, baseOffset, fileSize int64) (int64, error) {
	if fileSize == 0 {
		return baseOffset, nil
	}

	buf := make([]byte, fileSize)
	if _, err := f.ReadAt(buf, 0); err != nil {
		return 0, fmt.Errorf("read segment for scan: %w", err)
	}

	count := int64(0)
	pos := 0
	for pos < len(buf) {
		_, consumed, err := DecodeRecord(buf[pos:])
		if err != nil {
			// Partial write at the end of file — stop here; the caller can truncate if needed.
			break
		}
		pos += consumed
		count++
	}

	return baseOffset + count, nil
}

// Append encodes payload as a Record at nextOffset and writes it to the file.
// If syncMode is "sync" the OS page cache is flushed before returning.
func (s *segment) Append(_ context.Context, payload []byte) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	offset := s.nextOffset
	encoded, err := EncodeRecord(Record{Offset: offset, Payload: payload})
	if err != nil {
		return 0, fmt.Errorf("encode record at offset %d: %w", offset, err)
	}
	fmt.Println("------------------------here")
	if _, err := s.file.Write(encoded); err != nil {
		return 0, fmt.Errorf("write record at offset %d: %w", offset, err)
	}

	s.size += int64(len(encoded))
	s.nextOffset++
	fmt.Println("------------------------s.nextOffset", s.nextOffset)

	if s.syncMode == "sync" {
		if err := s.file.Sync(); err != nil {
			return 0, fmt.Errorf("sync segment after offset %d: %w", offset, err)
		}
	}

	return offset, nil
}

// Sync flushes the segment file to durable storage.
func (s *segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file.Sync()
}

// Close flushes and closes the underlying file.
func (s *segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.file.Sync(); err != nil {
		return err
	}
	return s.file.Close()
}

func (s *segment) BaseOffset() int64 {
	return s.baseOffset
}

func (s *segment) NextOffset() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextOffset
}

func (s *segment) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}
