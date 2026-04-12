package log

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

// BrokerLogConfig is the subset of BrokerConfig that PartitionLog needs.
type BrokerLogConfig struct {
	SegmentMaxBytes int64
	SyncMode        string // "sync" | "async"
	// IndexIntervalBytes controls the sparse index density per segment.
	// 0 means dense (one entry per record). > 0 means one entry per ~N bytes.
	// See DefaultIndexIntervalBytes for the recommended production value.
	IndexIntervalBytes int64
}

// PartitionLog manages the full lifecycle of one queue partition's log:
// multiple segments, rotation, and the unified read/write API.
type PartitionLog interface {
	Append(ctx context.Context, msg *models.Message) (offset int64, err error)
	Read(ctx context.Context, fromOffset int64, maxCount int) ([]models.Message, error)
	LatestOffset() int64
	Close() error
}

// partitionLog is the concrete implementation of PartitionLog.
type partitionLog struct {
	mu           sync.RWMutex
	dataDir      string
	queueName    string
	partitionIdx int
	cfg          BrokerLogConfig

	// Sorted slice of base offsets for every known segment (including the active one).
	baseOffsets []int64

	activeSegment *segment

	// readersMu protects the readers map independently of mu, so that Read
	// paths can lazily cache a new segmentReader without upgrading to a full
	// write lock on the entire partitionLog.
	readersMu sync.Mutex

	// Lazily-opened readers, keyed by segment baseOffset.
	// The active segment's file is also used here once opened for reading.
	readers map[int64]*segmentReader
}

// OpenPartitionLog opens (or creates) the partition log directory and
// returns a ready-to-use PartitionLog.
//
// It scans dataDir/queueName/partition_N/ for existing .log files, opens all
// existing segments as readers, and opens the last one as the active writer.
// If the directory is empty it creates the first segment at baseOffset=0.
func OpenPartitionLog(dataDir, queueName string, partitionIdx int, cfg BrokerLogConfig) (PartitionLog, error) {
	dir := filepath.Join(dataDir, queueName, fmt.Sprintf("partition_%d", partitionIdx))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create partition dir %s: %w", dir, err)
	}

	baseOffsets, err := scanSegmentBaseOffsets(dir)
	if err != nil {
		return nil, err
	}

	pl := &partitionLog{
		dataDir:      dataDir,
		queueName:    queueName,
		partitionIdx: partitionIdx,
		cfg:          cfg,
		baseOffsets:  baseOffsets,
		readers:      make(map[int64]*segmentReader),
	}

	if len(baseOffsets) == 0 {
		// Brand-new partition: create the first segment.
		seg, err := OpenSegment(dataDir, queueName, partitionIdx, 0, cfg.SyncMode)
		if err != nil {
			return nil, fmt.Errorf("create first segment: %w", err)
		}
		pl.activeSegment = seg
		pl.baseOffsets = []int64{0}
	} else {
		// Open the last segment as the active writer.
		lastBase := baseOffsets[len(baseOffsets)-1]
		seg, err := OpenSegment(dataDir, queueName, partitionIdx, lastBase, cfg.SyncMode)
		if err != nil {
			return nil, fmt.Errorf("open active segment (base=%d): %w", lastBase, err)
		}
		pl.activeSegment = seg
	}

	return pl, nil
}

// Append writes msg.Payload to the active segment and sets msg.Offset.
// It rotates to a new segment if the active segment has reached SegmentMaxBytes.
func (pl *partitionLog) Append(ctx context.Context, msg *models.Message) (int64, error) {
	pl.mu.Lock()
	defer pl.mu.Unlock()

	offset, err := pl.activeSegment.Append(ctx, msg.Payload)
	if err != nil {
		return 0, err
	}
	msg.Offset = offset

	// Rotate when the segment has grown past the configured limit.
	if pl.activeSegment.Size() >= pl.cfg.SegmentMaxBytes {
		if err := pl.rotate(); err != nil {
			return offset, fmt.Errorf("rotate after offset %d: %w", offset, err)
		}
	}

	return offset, nil
}

// rotate opens a new segment then retires the current active one.
// Must be called with pl.mu held for writing.
//
// The replacement segment is opened before the current one is closed so that a
// failure (e.g. disk full, permission error) leaves the partition in a usable
// state: the old segment is still open and subsequent Append calls continue to
// work, albeit on a segment that is slightly over the size limit.
//
// If the old-segment close fails after the new segment is already open, the
// error is discarded: the new segment is ready for writes, the old segment's
// data is already on disk, and failing the rotation at that point would cause
// Append to return an error for a message that was actually committed.  The
// orphaned file descriptor will be released when the process exits or when the
// OS reclaims it.
func (pl *partitionLog) rotate() error {
	nextBase := pl.activeSegment.NextOffset()

	// Open the replacement segment first.  If this fails the active segment is
	// still open and usable; the caller sees a rotation error but the partition
	// remains functional.
	newSeg, err := OpenSegment(pl.dataDir, pl.queueName, pl.partitionIdx, nextBase, pl.cfg.SyncMode)
	if err != nil {
		return fmt.Errorf("open new segment at base %d: %w", nextBase, err)
	}

	// Retire the old writer.  The cached reader (if any) for this segment
	// opened its own file handle via openReaderLocked, so closing the writer
	// handle here does not affect ongoing reads.
	_ = pl.activeSegment.Close() // non-fatal; see function comment above

	pl.activeSegment = newSeg
	pl.baseOffsets = append(pl.baseOffsets, nextBase)
	return nil
}

// Read returns up to maxCount messages starting at fromOffset.
// It transparently crosses segment boundaries if needed.
func (pl *partitionLog) Read(ctx context.Context, fromOffset int64, maxCount int) ([]models.Message, error) {
	pl.mu.RLock()
	defer pl.mu.RUnlock()

	if maxCount <= 0 {
		return nil, nil
	}

	// Find the index of the segment that should contain fromOffset.
	segIdx := pl.segmentIndexForOffset(fromOffset)
	if segIdx < 0 {
		return nil, ErrOffsetOutOfRange
	}

	var all []models.Message
	remaining := maxCount

	for i := segIdx; i < len(pl.baseOffsets) && remaining > 0; i++ {
		base := pl.baseOffsets[i]
		sr, err := pl.openReaderLocked(base)
		if err != nil {
			return nil, err
		}

		readFrom := fromOffset
		if i > segIdx {
			// For subsequent segments, start from their base offset.
			readFrom = base
		}

		msgs, err := sr.ReadFrom(ctx, readFrom, remaining)
		if err != nil {
			if errors.Is(err, ErrOffsetOutOfRange) {
				// This segment doesn't have the offset yet; stop here.
				break
			}
			return nil, err
		}

		all = append(all, msgs...)
		remaining -= len(msgs)
		// Advance fromOffset only matters for the first segment; subsequent
		// iterations always start at the segment's base.
	}

	if len(all) == 0 {
		return nil, ErrOffsetOutOfRange
	}
	return all, nil
}

// segmentIndexForOffset returns the index into pl.baseOffsets of the segment
// that should contain offset, or -1 if no segment can contain it.
// Must be called with at least a read lock held.
func (pl *partitionLog) segmentIndexForOffset(offset int64) int {
	// The segment for offset is the one with the largest baseOffset <= offset.
	idx := sort.Search(len(pl.baseOffsets), func(i int) bool {
		return pl.baseOffsets[i] > offset
	}) - 1
	if idx < 0 {
		return -1
	}
	return idx
}

// openReaderLocked returns (creating if necessary) a segmentReader for the
// segment starting at base. Must be called with at least a read lock held on pl.mu.
//
// The readers map is protected by its own readersMu so that concurrent Read
// calls can populate the cache without needing a full write lock on pl.mu.
// The file-open and index-build happen outside readersMu to keep the critical
// section short; a double-check on re-entry handles the race where two
// goroutines both find the cache cold and both open the same segment.
func (pl *partitionLog) openReaderLocked(base int64) (*segmentReader, error) {
	pl.readersMu.Lock()
	sr, ok := pl.readers[base]
	pl.readersMu.Unlock()
	if ok {
		return sr, nil
	}

	// Open a fresh read-only file handle for this segment (outside readersMu
	// because os.Open and BuildFromSegment can be slow).
	path := filepath.Join(
		pl.dataDir, pl.queueName,
		fmt.Sprintf("partition_%d", pl.partitionIdx),
		segmentFileName(base),
	)
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open segment for reading (base=%d): %w", base, err)
	}

	idx := newOffsetIndex(pl.cfg.IndexIntervalBytes)
	if err := idx.BuildFromSegment(f); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("build index for segment (base=%d): %w", base, err)
	}

	sr = &segmentReader{file: f, index: idx}

	pl.readersMu.Lock()
	// Another goroutine may have won the race; prefer the already-cached reader
	// and discard the duplicate file handle we just opened.
	if existing, ok := pl.readers[base]; ok {
		pl.readersMu.Unlock()
		_ = f.Close()
		return existing, nil
	}
	pl.readers[base] = sr
	pl.readersMu.Unlock()

	return sr, nil
}

// LatestOffset returns the offset of the last written record, or -1 if empty.
func (pl *partitionLog) LatestOffset() int64 {
	pl.mu.RLock()
	defer pl.mu.RUnlock()
	next := pl.activeSegment.NextOffset()
	if next == pl.activeSegment.BaseOffset() {
		// Active segment is empty; check if there are prior segments.
		if len(pl.baseOffsets) <= 1 {
			return -1
		}
		// The previous segment's last offset = its baseOffset - 1
		// (because offsets are contiguous across segments).
		return pl.baseOffsets[len(pl.baseOffsets)-1] - 1
	}
	return next - 1
}

// Close flushes and closes the active segment and all cached readers.
func (pl *partitionLog) Close() error {
	pl.mu.Lock()
	defer pl.mu.Unlock()

	var errs []error
	if err := pl.activeSegment.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close active segment: %w", err))
	}
	for base, sr := range pl.readers {
		if err := sr.file.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close reader (base=%d): %w", base, err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("partition log close errors: %v", errs)
	}
	return nil
}

// scanSegmentBaseOffsets reads dir and returns sorted base offsets parsed from
// segment file names (segment_NNNN.log).
func scanSegmentBaseOffsets(dir string) ([]int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read partition dir %s: %w", dir, err)
	}

	var bases []int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, "segment_") || !strings.HasSuffix(name, ".log") {
			continue
		}
		// segment_{baseOffset:020d}.log
		numStr := strings.TrimSuffix(strings.TrimPrefix(name, "segment_"), ".log")
		base, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil {
			continue
		}
		bases = append(bases, base)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}
