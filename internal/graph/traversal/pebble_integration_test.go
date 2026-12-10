package traversal

import (
	"context"
	"slices"
	"testing"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/storage"
)

func TestTraversalOnPersistedPebbleStore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Write full 7-service topology to Pebble and close.
	s1, err := storage.OpenPebbleStore(dir, true)
	if err != nil {
		t.Fatalf("open session 1: %v", err)
	}
	ids := seedClusterTopology(t, s1)
	if err := s1.Close(); err != nil {
		t.Fatalf("close session 1: %v", err)
	}

	// Reopen from disk and run Day 2 algorithms directly on PebbleStore.
	s2, err := storage.OpenPebbleStore(dir, true)
	if err != nil {
		t.Fatalf("open session 2: %v", err)
	}
	defer s2.Close()

	blast, err := BlastRadius(ctx, s2, "postgres", 0)
	if err != nil {
		t.Fatalf("BlastRadius on PebbleStore failed: %v", err)
	}
	wantBlast := []Step{
		{VertexID: "postgres", Depth: 0, ViaEdgeID: ""},
		{VertexID: "auth", Depth: 1, ViaEdgeID: "e2"},
		{VertexID: "api-gateway", Depth: 2, ViaEdgeID: "e1"},
	}
	if !slices.Equal(blast, wantBlast) {
		t.Fatalf("BlastRadius = %+v, want %+v", blast, wantBlast)
	}

	bootOrder, err := TopoSort(ctx, s2, ids, model.DirectionIn, "DEPENDS_ON")
	if err != nil {
		t.Fatalf("TopoSort on PebbleStore failed: %v", err)
	}
	if len(bootOrder) != len(ids) {
		t.Fatalf("TopoSort returned %d services, want %d", len(bootOrder), len(ids))
	}
}
