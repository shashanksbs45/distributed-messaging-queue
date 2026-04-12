package log

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shashanksbs45/distributed-messaging-queue/internal/models"
)

func testCfg(segMaxBytes int64) BrokerLogConfig {
	return BrokerLogConfig{
		SegmentMaxBytes: segMaxBytes,
		SyncMode:        "async",
	}
}

func TestPartitionLog_AppendAndReadFive(t *testing.T) {
	pl, err := OpenPartitionLog(t.TempDir(), "testq", 0, testCfg(1<<20))
	if err != nil {
		t.Fatal(err)
	}
	defer pl.Close()

	ctx := context.Background()
	for i := range 5 {
		msg := &models.Message{Payload: []byte(fmt.Sprintf("msg-%d", i))}
		if _, err := pl.Append(ctx, msg); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	msgs, err := pl.Read(ctx, 0, 5)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(msgs) != 5 {
		t.Fatalf("expected 5 messages, got %d", len(msgs))
	}
	for i, m := range msgs {
		if m.Offset != int64(i) {
			t.Errorf("msgs[%d].Offset = %d, want %d", i, m.Offset, i)
		}
		want := fmt.Sprintf("msg-%d", i)
		if string(m.Payload) != want {
			t.Errorf("msgs[%d].Payload = %q, want %q", i, m.Payload, want)
		}
	}
}

func TestPartitionLog_LatestOffset(t *testing.T) {
	pl, err := OpenPartitionLog(t.TempDir(), "testq", 0, testCfg(1<<20))
	if err != nil {
		t.Fatal(err)
	}
	defer pl.Close()

	if got := pl.LatestOffset(); got != -1 {
		t.Errorf("LatestOffset on empty log = %d, want -1", got)
	}

	ctx := context.Background()
	for i := range 3 {
		msg := &models.Message{Payload: []byte("x")}
		if _, err := pl.Append(ctx, msg); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if got := pl.LatestOffset(); got != 2 {
		t.Errorf("LatestOffset = %d, want 2", got)
	}
}

// TestPartitionLog_Rotation writes messages until the segment rotates, then
// verifies that a second .log file was created.
func TestPartitionLog_Rotation(t *testing.T) {
	dataDir := t.TempDir()
	// Use a very small segment limit so rotation happens quickly.
	// Each record is sizeFixed (20 bytes) + len(payload) bytes.
	// With a 10-byte payload, each record is ~30 bytes.
	// Set the limit to 512 bytes → rotation after ~17 records.
	cfg := testCfg(512)

	pl, err := OpenPartitionLog(dataDir, "rq", 0, cfg)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	const total = 30
	for i := range total {
		msg := &models.Message{Payload: []byte(fmt.Sprintf("payload-%02d", i))}
		if _, err := pl.Append(ctx, msg); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := pl.Close(); err != nil {
		t.Fatal(err)
	}

	// Count .log files in the partition directory.
	dir := filepath.Join(dataDir, "rq", "partition_0")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var logFiles []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			logFiles = append(logFiles, e.Name())
		}
	}
	if len(logFiles) < 2 {
		t.Errorf("expected at least 2 segment files after rotation, got %d: %v", len(logFiles), logFiles)
	}
}

// TestPartitionLog_ReadAcrossSegments writes enough records to span two
// segments and verifies that Read returns them in order across the boundary.
func TestPartitionLog_ReadAcrossSegments(t *testing.T) {
	dataDir := t.TempDir()
	cfg := testCfg(512)

	pl, err := OpenPartitionLog(dataDir, "sq", 0, cfg)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	const total = 30
	for i := range total {
		msg := &models.Message{Payload: []byte(fmt.Sprintf("payload-%02d", i))}
		if _, err := pl.Append(ctx, msg); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	msgs, err := pl.Read(ctx, 0, total)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(msgs) != total {
		t.Fatalf("expected %d messages, got %d", total, len(msgs))
	}
	for i, m := range msgs {
		if m.Offset != int64(i) {
			t.Errorf("msgs[%d].Offset = %d, want %d", i, m.Offset, i)
		}
		want := fmt.Sprintf("payload-%02d", i)
		if string(m.Payload) != want {
			t.Errorf("msgs[%d].Payload = %q, want %q", i, m.Payload, want)
		}
	}

	pl.Close()
}

// TestPartitionLog_Reopen verifies that a partition log reopened from disk
// recovers correctly and can continue appending from where it left off.
func TestPartitionLog_Reopen(t *testing.T) {
	dataDir := t.TempDir()
	cfg := testCfg(1 << 20)

	pl, err := OpenPartitionLog(dataDir, "reoq", 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := range 5 {
		msg := &models.Message{Payload: []byte(fmt.Sprintf("m%d", i))}
		if _, err := pl.Append(ctx, msg); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := pl.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and append more.
	pl2, err := OpenPartitionLog(dataDir, "reoq", 0, cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer pl2.Close()

	for i := 5; i < 8; i++ {
		msg := &models.Message{Payload: []byte(fmt.Sprintf("m%d", i))}
		offset, err := pl2.Append(ctx, msg)
		if err != nil {
			t.Fatalf("Append %d after reopen: %v", i, err)
		}
		if offset != int64(i) {
			t.Errorf("expected offset %d after reopen, got %d", i, offset)
		}
	}

	msgs, err := pl2.Read(ctx, 0, 8)
	if err != nil {
		t.Fatalf("Read after reopen: %v", err)
	}
	if len(msgs) != 8 {
		t.Fatalf("expected 8 messages after reopen, got %d", len(msgs))
	}
}
