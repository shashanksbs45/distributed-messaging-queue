package log

import (
	"bufio"
	"io"
	"math"
	"os"
)

// indexEntry maps a logical offset to its byte position in the .log file.
type indexEntry struct {
	offset  int64
	bytePos int64
}

// offsetIndex is a sparse in-memory index from logical offset → byte offset.
// It is not persisted to disk; BuildFromSegment reconstructs it on startup.
// Entries must be appended in strictly increasing offset order.
type offsetIndex struct {
	entries []indexEntry
}

// Add appends a new entry. Callers must add entries in offset order.
func (idx *offsetIndex) Add(offset, bytePos int64) {
	idx.entries = append(idx.entries, indexEntry{offset: offset, bytePos: bytePos})
}

// Lookup returns the byte position for fromOffset using the following rules:
//   - Exact match: returns the stored bytePos and true.
//   - No exact match: returns the bytePos of the largest entry whose offset < fromOffset
//     and true, so the caller can seek near the target and scan forward.
//   - fromOffset is smaller than every entry (or the index is empty): returns 0, false,
//     meaning the caller should scan from the start of the file.
func (idx *offsetIndex) Lookup(offset int64) (int64, bool) {
	if len(idx.entries) == 0 {
		return 0, false
	}

	// Binary search for the floor: largest entry with entry.offset <= offset.
	lo, hi := 0, len(idx.entries)-1
	floor := -1

	for lo <= hi {
		mid := (lo + hi) / 2
		e := idx.entries[mid]
		if e.offset == offset {
			return e.bytePos, true
		} else if e.offset < offset {
			floor = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}

	if floor == -1 {
		// Every entry is > offset; caller must scan from byte 0.
		return 0, false
	}
	return idx.entries[floor].bytePos, true
}

// BuildFromSegment scans f from byte 0, decodes every Record, and populates
// the index with one entry per record. The index is cleared before scanning.
// Records are decoded sequentially through a buffered reader so the full
// segment file is never loaded into memory at once.
func (idx *offsetIndex) BuildFromSegment(f *os.File) error {
	idx.entries = idx.entries[:0] // clear before repopulating

	// io.NewSectionReader uses ReadAt, so it starts at byte 0 regardless of
	// the file's current seek position (which may be at EOF after a write pass).
	sr := io.NewSectionReader(f, 0, math.MaxInt64)
	br := bufio.NewReaderSize(sr, 64*1024)
	pos := int64(0)

	for {
		rec, err := DecodeRecordFrom(br)
		if err != nil {
			// ErrInsufficientData at a clean EOF or truncated tail — stop here.
			// ErrCorruptRecord also stops scanning; the good entries already added
			// are still usable for reads up to this point.
			break
		}
		idx.Add(rec.Offset, pos)
		pos += int64(sizeFixed + len(rec.Payload))
	}
	return nil
}
