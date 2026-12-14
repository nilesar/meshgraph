package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"meshgraph/internal/graph/model"
)

func TestWALAppendReplayAndTornTailRecovery(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "mutations.wal")

	w, err := Open(walPath, true)
	if err != nil {
		t.Fatalf("Open WAL: %v", err)
	}

	const total = 100
	for i := 1; i <= total; i++ {
		v := model.Vertex{
			ID:         fmt.Sprintf("svc-%03d", i),
			Label:      "Service",
			Properties: map[string]string{"status": "HEALTHY"},
			Version:    int64(i),
		}
		if err := w.Append(Record{Version: int64(i), Op: OpCreateVertex, Vertex: &v}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close WAL: %v", err)
	}

	// Corrupt the final 5 bytes of the 100th record.
	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	for i := len(raw) - 5; i < len(raw); i++ {
		raw[i] ^= 0xFF
	}
	if err := os.WriteFile(walPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	// Strict Replay must flag corruption.
	if err := Replay(walPath, nil); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord on corrupted WAL, got %v", err)
	}

	// Recover must replay the first 99 valid records and truncate the corrupt 100th tail.
	var replayed []Record
	validOffset, err := Recover(walPath, func(rec Record) error {
		replayed = append(replayed, rec)
		return nil
	})
	if err != nil {
		t.Fatalf("Recover failed: %v", err)
	}
	if len(replayed) != total-1 {
		t.Fatalf("replayed %d records, want %d", len(replayed), total-1)
	}
	if replayed[0].Version != 1 || replayed[len(replayed)-1].Version != 99 {
		t.Fatalf("unexpected version range: first=%d last=%d", replayed[0].Version, replayed[len(replayed)-1].Version)
	}

	info, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != validOffset {
		t.Fatalf("file size after Recover = %d, want truncated offset %d", info.Size(), validOffset)
	}

	// Reopening and appending a fresh record after recovery must replay cleanly.
	w2, err := Open(walPath, true)
	if err != nil {
		t.Fatal(err)
	}
	v100 := model.Vertex{ID: "svc-100", Label: "Service", Version: 100}
	if err := w2.Append(Record{Version: 100, Op: OpCreateVertex, Vertex: &v100}); err != nil {
		t.Fatal(err)
	}
	_ = w2.Close()

	var count int
	if err := Replay(walPath, func(rec Record) error {
		count++
		return nil
	}); err != nil {
		t.Fatalf("Replay after recovery failed: %v", err)
	}
	if count != total {
		t.Fatalf("replayed %d records after recovery+append, want %d", count, total)
	}
}
