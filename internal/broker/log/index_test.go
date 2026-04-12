package log

import (
	"os"
	"testing"
)

func TestLookup_EmptyIndex(t *testing.T) {
	idx := &offsetIndex{}
	bytePos, ok := idx.Lookup(5)
	if ok {
		t.Errorf("expected ok=false on empty index, got true")
	}
	if bytePos != 0 {
		t.Errorf("expected bytePos=0 on empty index, got %d", bytePos)
	}
}

func TestLookup_SingleEntry_ExactMatch(t *testing.T) {
	idx := &offsetIndex{}
	idx.Add(10, 128)

	bytePos, ok := idx.Lookup(10)
	if !ok {
		t.Error("expected ok=true for exact match")
	}
	if bytePos != 128 {
		t.Errorf("expected bytePos=128, got %d", bytePos)
	}
}

func TestLookup_SingleEntry_BelowRange(t *testing.T) {
	idx := &offsetIndex{}
	idx.Add(10, 128)

	// fromOffset is less than the only entry → caller scans from byte 0.
	bytePos, ok := idx.Lookup(5)
	if ok {
		t.Error("expected ok=false when target is below every entry")
	}
	if bytePos != 0 {
		t.Errorf("expected bytePos=0, got %d", bytePos)
	}
}

func TestLookup_MultiEntry_ExactMatch(t *testing.T) {
	idx := &offsetIndex{}
	idx.Add(0, 0)
	idx.Add(3, 60)
	idx.Add(6, 120)
	idx.Add(9, 180)

	bytePos, ok := idx.Lookup(6)
	if !ok {
		t.Error("expected ok=true for exact match at offset 6")
	}
	if bytePos != 120 {
		t.Errorf("expected bytePos=120, got %d", bytePos)
	}
}

func TestLookup_MultiEntry_FloorBetweenEntries(t *testing.T) {
	idx := &offsetIndex{}
	idx.Add(0, 0)
	idx.Add(3, 60)
	idx.Add(6, 120)
	idx.Add(9, 180)

	// Offset 4 is between entries 3 (bytePos=60) and 6 (bytePos=120).
	// Expect the floor: bytePos for offset 3.
	bytePos, ok := idx.Lookup(4)
	if !ok {
		t.Error("expected ok=true when a floor entry exists")
	}
	if bytePos != 60 {
		t.Errorf("expected bytePos=60 (floor at offset 3), got %d", bytePos)
	}
}

func TestLookup_MultiEntry_FloorAtLast(t *testing.T) {
	idx := &offsetIndex{}
	idx.Add(0, 0)
	idx.Add(5, 100)

	// Offset 7 is beyond all entries; floor is offset 5.
	bytePos, ok := idx.Lookup(7)
	if !ok {
		t.Error("expected ok=true when a floor entry exists")
	}
	if bytePos != 100 {
		t.Errorf("expected bytePos=100 (floor at offset 5), got %d", bytePos)
	}
}

func TestBuildFromSegment_Dense(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "seg*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	for i := int64(0); i < 5; i++ {
		enc, err := EncodeRecord(Record{Offset: i, Payload: []byte("x")})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(enc); err != nil {
			t.Fatal(err)
		}
	}

	idx := newOffsetIndex(0) // intervalBytes=0 → dense: one entry per record
	if err := idx.BuildFromSegment(f); err != nil {
		t.Fatalf("BuildFromSegment: %v", err)
	}

	if len(idx.entries) != 5 {
		t.Fatalf("expected 5 index entries for dense mode, got %d", len(idx.entries))
	}

	// Every offset has an exact entry; byte positions are strictly sequential.
	for i := int64(0); i < 5; i++ {
		pos, ok := idx.Lookup(i)
		if !ok {
			t.Errorf("Lookup(%d) returned ok=false", i)
		}
		wantPos := i * int64(sizeFixed+1) // 1-byte payload per record
		if pos != wantPos {
			t.Errorf("Lookup(%d): got bytePos=%d, want %d", i, pos, wantPos)
		}
	}
}

func TestBuildFromSegment_Sparse(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "seg*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Each record: sizeFixed(20) + 1-byte payload = 21 bytes.
	// intervalBytes=42 (two record-widths) → indexed offsets: 0, 2, 4.
	const recordSize = sizeFixed + 1
	const interval = 2 * recordSize // 42 bytes

	for i := int64(0); i < 5; i++ {
		enc, err := EncodeRecord(Record{Offset: i, Payload: []byte("x")})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(enc); err != nil {
			t.Fatal(err)
		}
	}

	idx := newOffsetIndex(interval)
	if err := idx.BuildFromSegment(f); err != nil {
		t.Fatalf("BuildFromSegment: %v", err)
	}

	// Only offsets 0, 2, 4 should be indexed.
	if len(idx.entries) != 3 {
		t.Fatalf("expected 3 sparse entries, got %d", len(idx.entries))
	}
	for i, want := range []int64{0, 2, 4} {
		if idx.entries[i].offset != want {
			t.Errorf("entries[%d].offset = %d, want %d", i, idx.entries[i].offset, want)
		}
	}

	// All Lookups must return ok=true: offset 0 is always indexed, so every
	// offset has at least a floor entry. Non-indexed offsets return the
	// nearest indexed position below them so the reader can scan forward.
	cases := []struct {
		offset      int64
		wantBytePos int64
	}{
		{0, 0},
		{1, 0},                    // floor at offset 0
		{2, 2 * recordSize},
		{3, 2 * recordSize},       // floor at offset 2
		{4, 4 * recordSize},
	}
	for _, tc := range cases {
		pos, ok := idx.Lookup(tc.offset)
		if !ok {
			t.Errorf("Lookup(%d): ok=false, want true", tc.offset)
		}
		if pos != tc.wantBytePos {
			t.Errorf("Lookup(%d): bytePos=%d, want %d", tc.offset, pos, tc.wantBytePos)
		}
	}
}
