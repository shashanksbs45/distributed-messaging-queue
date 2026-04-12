package log

import (
	"context"
	"testing"
)

const testQueue = "orders"
const testPartition = 0

// openTestSegment creates a fresh segment rooted in dir with async sync mode.
func openTestSegment(t *testing.T, dir string, baseOffset int64) *segment {
	t.Helper()
	seg, err := OpenSegment(dir, testQueue, testPartition, baseOffset, "async")
	if err != nil {
		t.Fatalf("OpenSegment: %v", err)
	}
	return seg
}

func TestAppendThreeRecords(t *testing.T) {
	dir := t.TempDir()
	seg := openTestSegment(t, dir, 0)
	defer seg.Close()

	ctx := context.Background()
	payloads := [][]byte{[]byte("first"), []byte("second"), []byte("third")}

	for i, p := range payloads {
		off, err := seg.Append(ctx, p)
		if err != nil {
			t.Fatalf("Append[%d]: %v", i, err)
		}
		if off != int64(i) {
			t.Errorf("Append[%d]: got offset %d, want %d", i, off, i)
		}
	}

	if got, want := seg.NextOffset(), int64(3); got != want {
		t.Errorf("NextOffset: got %d, want %d", got, want)
	}
	if seg.BaseOffset() != 0 {
		t.Errorf("BaseOffset: got %d, want 0", seg.BaseOffset())
	}
}

func TestSizeTracking(t *testing.T) {
	dir := t.TempDir()
	seg := openTestSegment(t, dir, 0)
	defer seg.Close()

	ctx := context.Background()
	payload := make([]byte, 128) // fixed-size payload for predictable size math

	const records = 5
	for i := 0; i < records; i++ {
		if _, err := seg.Append(ctx, payload); err != nil {
			t.Fatalf("Append[%d]: %v", i, err)
		}
	}

	// Each record: sizeFixed (20 bytes) + 128 bytes payload = 148 bytes
	wantSize := int64(records * (sizeFixed + len(payload)))
	if seg.Size() != wantSize {
		t.Errorf("Size: got %d, want %d", seg.Size(), wantSize)
	}
}

func TestCloseAndReopen(t *testing.T) {
	dir := t.TempDir()
	const base = int64(10)

	// Write records and close.
	seg := openTestSegment(t, dir, base)
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		if _, err := seg.Append(ctx, []byte("payload")); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	sizeAfterWrite := seg.Size()
	if err := seg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify state is recovered.
	seg2 := openTestSegment(t, dir, base)
	defer seg2.Close()

	if seg2.BaseOffset() != base {
		t.Errorf("BaseOffset after reopen: got %d, want %d", seg2.BaseOffset(), base)
	}
	if seg2.NextOffset() != base+4 {
		t.Errorf("NextOffset after reopen: got %d, want %d", seg2.NextOffset(), base+4)
	}
	if seg2.Size() != sizeAfterWrite {
		t.Errorf("Size after reopen: got %d, want %d", seg2.Size(), sizeAfterWrite)
	}
}
