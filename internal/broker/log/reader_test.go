package log

import (
	"context"
	"os"
	"testing"
)

// buildTempSegment writes count records (offsets 0..count-1) to a temp file
// and returns the open *os.File. The caller is responsible for closing it.
func buildTempSegment(t *testing.T, count int) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "seg*.log")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; i++ {
		enc, err := EncodeRecord(Record{
			Offset:  int64(i),
			Payload: []byte("payload"),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(enc); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func TestReadFrom_Basic(t *testing.T) {
	f := buildTempSegment(t, 10)
	defer f.Close()

	idx := &offsetIndex{}
	if err := idx.BuildFromSegment(f); err != nil {
		t.Fatal(err)
	}

	sr := NewSegmentReader(f, idx)
	msgs, err := sr.ReadFrom(context.Background(), 3, 4)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}

	if len(msgs) != 4 {
		t.Fatalf("expected 4 messages, got %d", len(msgs))
	}

	expected := []int64{3, 4, 5, 6}
	for i, m := range msgs {
		if m.Offset != expected[i] {
			t.Errorf("msgs[%d].Offset = %d, want %d", i, m.Offset, expected[i])
		}
	}
}

func TestReadFrom_FromBeginning(t *testing.T) {
	f := buildTempSegment(t, 5)
	defer f.Close()

	idx := &offsetIndex{}
	if err := idx.BuildFromSegment(f); err != nil {
		t.Fatal(err)
	}

	sr := NewSegmentReader(f, idx)
	msgs, err := sr.ReadFrom(context.Background(), 0, 5)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(msgs) != 5 {
		t.Fatalf("expected 5 messages, got %d", len(msgs))
	}
}

func TestReadFrom_MaxCountClamps(t *testing.T) {
	f := buildTempSegment(t, 10)
	defer f.Close()

	idx := &offsetIndex{}
	if err := idx.BuildFromSegment(f); err != nil {
		t.Fatal(err)
	}

	sr := NewSegmentReader(f, idx)
	msgs, err := sr.ReadFrom(context.Background(), 0, 3)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(msgs) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(msgs))
	}
}

func TestReadFrom_OffsetOutOfRange(t *testing.T) {
	f := buildTempSegment(t, 5) // offsets 0-4
	defer f.Close()

	idx := &offsetIndex{}
	if err := idx.BuildFromSegment(f); err != nil {
		t.Fatal(err)
	}

	sr := NewSegmentReader(f, idx)
	_, err := sr.ReadFrom(context.Background(), 10, 1)
	if err != ErrOffsetOutOfRange {
		t.Errorf("expected ErrOffsetOutOfRange, got %v", err)
	}
}

func TestReadFrom_EmptySegment(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "seg*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	idx := &offsetIndex{}

	sr := NewSegmentReader(f, idx)
	_, err = sr.ReadFrom(context.Background(), 0, 1)
	if err != ErrOffsetOutOfRange {
		t.Errorf("expected ErrOffsetOutOfRange on empty segment, got %v", err)
	}
}

func TestReadFrom_LastRecord(t *testing.T) {
	f := buildTempSegment(t, 5) // offsets 0-4
	defer f.Close()

	idx := &offsetIndex{}
	if err := idx.BuildFromSegment(f); err != nil {
		t.Fatal(err)
	}

	sr := NewSegmentReader(f, idx)
	msgs, err := sr.ReadFrom(context.Background(), 4, 10)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].Offset != 4 {
		t.Errorf("expected offset 4, got %d", msgs[0].Offset)
	}
}
