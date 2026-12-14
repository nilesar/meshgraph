package snapshot

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/storage"
	"meshgraph/internal/graph/traversal"
)

func TestReconstructAtVersion10OutOf50(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	ps, err := storage.OpenPebbleStore(dir, false)
	if err != nil {
		t.Fatalf("OpenPebbleStore: %v", err)
	}
	walPath := ps.WALPath()

	// Execute 50 mutations:
	//   v1..v10:  create svc-01..svc-10 with status="INITIAL"
	//   v11..v20: create edges svc-02->svc-01 .. svc-10->svc-01 (9 edges) + update svc-01 status="DEGRADED"
	//   v21..v50: create svc-21..svc-50
	for i := 1; i <= 10; i++ {
		if _, err := ps.CreateVertex(ctx, model.Vertex{
			ID:         fmt.Sprintf("svc-%02d", i),
			Label:      "Service",
			Properties: map[string]string{"status": "INITIAL"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 2; i <= 10; i++ {
		if _, err := ps.CreateEdge(ctx, model.Edge{
			ID:       fmt.Sprintf("e-%02d", i),
			SourceID: fmt.Sprintf("svc-%02d", i),
			TargetID: "svc-01",
			Relation: "DEPENDS_ON",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ps.UpdateVertex(ctx, model.Vertex{
		ID:         "svc-01",
		Label:      "Database",
		Properties: map[string]string{"status": "DEGRADED"},
	}); err != nil {
		t.Fatal(err)
	}
	for i := 21; i <= 50; i++ {
		if _, err := ps.CreateVertex(ctx, model.Vertex{
			ID:         fmt.Sprintf("svc-%02d", i),
			Label:      "Service",
			Properties: map[string]string{"status": "LATER"},
		}); err != nil {
			t.Fatal(err)
		}
	}

	liveVer, err := ps.GraphVersion(ctx)
	if err != nil || liveVer != 50 {
		t.Fatalf("live version = %d, want 50 (err=%v)", liveVer, err)
	}

	// Reconstruct online at version 10 while PebbleStore is still open.
	hist10, err := ReconstructAt(ctx, walPath, 10)
	if err != nil {
		t.Fatalf("ReconstructAt(10): %v", err)
	}
	defer hist10.Close()

	if ver, err := hist10.GraphVersion(ctx); err != nil || ver != 10 {
		t.Fatalf("hist10 version = %d, want 10 (err=%v)", ver, err)
	}

	// svc-01 must still have its version-10 properties and label (before v20 update).
	svc1, err := hist10.GetVertex(ctx, "svc-01")
	if err != nil || svc1.Label != "Service" || svc1.Properties["status"] != "INITIAL" {
		t.Fatalf("hist10 svc-01 = %+v, want Service/INITIAL (err=%v)", svc1, err)
	}

	// No edges existed yet at version 10 (edges were added at v11..v19).
	inEdges, err := hist10.GetNeighbors(ctx, "svc-01", model.DirectionIn, "DEPENDS_ON")
	if err != nil || len(inEdges) != 0 {
		t.Fatalf("hist10 expected 0 incoming edges on svc-01, got %d (err=%v)", len(inEdges), err)
	}

	// Vertices created after version 10 must not exist.
	if _, err := hist10.GetVertex(ctx, "svc-21"); !errors.Is(err, model.ErrVertexNotFound) {
		t.Fatalf("hist10 should not contain svc-21, got err=%v", err)
	}

	// Reconstruct at version 20: all 9 edges and the DEGRADED status update must appear.
	hist20, err := ReconstructAt(ctx, walPath, 20)
	if err != nil {
		t.Fatalf("ReconstructAt(20): %v", err)
	}
	defer hist20.Close()

	blast20, err := traversal.BlastRadius(ctx, hist20, "svc-01", 0)
	if err != nil {
		t.Fatalf("BlastRadius on hist20: %v", err)
	}
	if len(blast20) != 10 {
		t.Fatalf("hist20 blast radius = %d vertices, want 10", len(blast20))
	}

	// Boundary checks: version 0, negative version, and version > latest (50).
	hist0, err := ReconstructAt(ctx, walPath, 0)
	if err != nil {
		t.Fatalf("ReconstructAt(0): %v", err)
	}
	if ver, _ := hist0.GraphVersion(ctx); ver != 0 {
		t.Fatalf("hist0 version = %d, want 0", ver)
	}
	_ = hist0.Close()

	if _, err := ReconstructAt(ctx, walPath, -1); !errors.Is(err, model.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for negative version, got %v", err)
	}

	histFull, err := ReconstructAt(ctx, walPath, 100)
	if err != nil {
		t.Fatalf("ReconstructAt(100): %v", err)
	}
	if ver, _ := histFull.GraphVersion(ctx); ver != 50 {
		t.Fatalf("histFull version = %d, want 50", ver)
	}
	_ = histFull.Close()

	if err := ps.Close(); err != nil {
		t.Fatalf("Close PebbleStore: %v", err)
	}
}
