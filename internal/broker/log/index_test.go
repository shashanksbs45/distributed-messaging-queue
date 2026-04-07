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

func TestBuildFromSegment(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "seg*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write 5 records.
	for i := int64(0); i < 5; i++ {
		enc, err := EncodeRecord(Record{Offset: i, Payload: []byte("x")})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(enc); err != nil {
			t.Fatal(err)
		}
	}

	idx := &offsetIndex{}
	if err := idx.BuildFromSegment(f); err != nil {
		t.Fatalf("BuildFromSegment: %v", err)
	}

	if len(idx.entries) != 5 {
		t.Fatalf("expected 5 index entries, got %d", len(idx.entries))
	}

	// All exact lookups should succeed.
	for i := int64(0); i < 5; i++ {
		_, ok := idx.Lookup(i)
		if !ok {
			t.Errorf("Lookup(%d) returned ok=false after BuildFromSegment", i)
		}
	}
}
