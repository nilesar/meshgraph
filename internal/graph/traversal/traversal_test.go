package traversal

import (
	"context"
	"errors"
	"slices"
	"testing"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/storage"
)

func seedClusterTopology(t *testing.T, s storage.Store) []string {
	t.Helper()
	ctx := context.Background()

	ids := []string{
		"api-gateway",
		"auth",
		"postgres",
		"payment",
		"redis",
		"order",
		"notification",
	}
	for _, id := range ids {
		if _, err := s.CreateVertex(ctx, model.Vertex{ID: id, Label: "Service"}); err != nil {
			t.Fatalf("CreateVertex(%s): %v", id, err)
		}
	}

	edges := []model.Edge{
		{ID: "e1", SourceID: "api-gateway", TargetID: "auth", Relation: "DEPENDS_ON"},
		{ID: "e2", SourceID: "auth", TargetID: "postgres", Relation: "DEPENDS_ON"},
		{ID: "e3", SourceID: "payment", TargetID: "redis", Relation: "DEPENDS_ON"},
		{ID: "e4", SourceID: "order", TargetID: "payment", Relation: "DEPENDS_ON"},
		{ID: "e5", SourceID: "notification", TargetID: "order", Relation: "DEPENDS_ON"},
		{ID: "e6", SourceID: "auth", TargetID: "redis", Relation: "CACHE_READ"},
	}
	for _, e := range edges {
		if _, err := s.CreateEdge(ctx, e); err != nil {
			t.Fatalf("CreateEdge(%s): %v", e.ID, err)
		}
	}

	return ids
}

func TestBlastRadius(t *testing.T) {
	ctx := context.Background()
	s := storage.NewMemoryStore()
	defer s.Close()
	seedClusterTopology(t, s)

	// PostgreSQL outage should impact postgres (0), auth (1), api-gateway (2),
	// and never touch payment, order, notification, or redis.
	steps, err := BlastRadius(ctx, s, "postgres", 0)
	if err != nil {
		t.Fatalf("BlastRadius(postgres) failed: %v", err)
	}

	want := []Step{
		{VertexID: "postgres", Depth: 0, ViaEdgeID: ""},
		{VertexID: "auth", Depth: 1, ViaEdgeID: "e2"},
		{VertexID: "api-gateway", Depth: 2, ViaEdgeID: "e1"},
	}
	if !slices.Equal(steps, want) {
		t.Fatalf("BlastRadius(postgres) = %+v, want %+v", steps, want)
	}

	// Redis outage should follow only DEPENDS_ON (ignoring auth's CACHE_READ edge)
	// and stop at MaxDepth = 2.
	redisSteps, err := BlastRadius(ctx, s, "redis", 2)
	if err != nil {
		t.Fatalf("BlastRadius(redis) failed: %v", err)
	}
	wantRedis := []Step{
		{VertexID: "redis", Depth: 0, ViaEdgeID: ""},
		{VertexID: "payment", Depth: 1, ViaEdgeID: "e3"},
		{VertexID: "order", Depth: 2, ViaEdgeID: "e4"},
	}
	if !slices.Equal(redisSteps, wantRedis) {
		t.Fatalf("BlastRadius(redis, maxDepth=2) = %+v, want %+v", redisSteps, wantRedis)
	}
}

func TestBFSBoundsAndCancellation(t *testing.T) {
	ctx := context.Background()
	s := storage.NewMemoryStore()
	defer s.Close()
	seedClusterTopology(t, s)

	steps, err := BFS(ctx, s, "redis", Options{
		Direction:      model.DirectionIn,
		RelationFilter: "DEPENDS_ON",
		MaxResults:     2,
	})
	if err != nil {
		t.Fatalf("BFS failed: %v", err)
	}
	if len(steps) != 2 {
		t.Fatalf("expected 2 results due to MaxResults, got %d (%+v)", len(steps), steps)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := BFS(canceledCtx, s, "postgres", Options{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestHasCycle(t *testing.T) {
	ctx := context.Background()
	s := storage.NewMemoryStore()
	defer s.Close()

	// Acyclic diamond DAG: A -> B, A -> C, B -> D, C -> D
	for _, id := range []string{"A", "B", "C", "D"} {
		_, _ = s.CreateVertex(ctx, model.Vertex{ID: id})
	}
	_, _ = s.CreateEdge(ctx, model.Edge{ID: "e1", SourceID: "A", TargetID: "B", Relation: "NEXT"})
	_, _ = s.CreateEdge(ctx, model.Edge{ID: "e2", SourceID: "A", TargetID: "C", Relation: "NEXT"})
	_, _ = s.CreateEdge(ctx, model.Edge{ID: "e3", SourceID: "B", TargetID: "D", Relation: "NEXT"})
	_, _ = s.CreateEdge(ctx, model.Edge{ID: "e4", SourceID: "C", TargetID: "D", Relation: "NEXT"})

	if cycle, found, err := HasCycle(ctx, s, []string{"A", "B", "C", "D"}, model.DirectionOut, "NEXT"); err != nil || found {
		t.Fatalf("expected no cycle in diamond DAG, got cycle=%v found=%v err=%v", cycle, found, err)
	}

	// Add back-edge D -> B to create cycle B -> D -> B
	_, _ = s.CreateEdge(ctx, model.Edge{ID: "e5", SourceID: "D", TargetID: "B", Relation: "NEXT"})
	cycle, found, err := HasCycle(ctx, s, []string{"A", "B", "C", "D"}, model.DirectionOut, "NEXT")
	if err != nil || !found {
		t.Fatalf("expected cycle to be detected, got found=%v err=%v", found, err)
	}
	wantCycle := []string{"B", "D", "B"}
	if !slices.Equal(cycle, wantCycle) {
		t.Fatalf("got cycle %v, want %v", cycle, wantCycle)
	}
}

func TestTopoSort(t *testing.T) {
	ctx := context.Background()
	s := storage.NewMemoryStore()
	defer s.Close()
	ids := seedClusterTopology(t, s)

	// DirectionIn on DEPENDS_ON orders infrastructure dependencies before dependents.
	bootOrder, err := TopoSort(ctx, s, ids, model.DirectionIn, "DEPENDS_ON")
	if err != nil {
		t.Fatalf("TopoSort failed: %v", err)
	}

	pos := make(map[string]int, len(bootOrder))
	for i, id := range bootOrder {
		pos[id] = i
	}

	mustPrecede := [][2]string{
		{"postgres", "auth"},
		{"auth", "api-gateway"},
		{"redis", "payment"},
		{"payment", "order"},
		{"order", "notification"},
	}
	for _, pair := range mustPrecede {
		if pos[pair[0]] >= pos[pair[1]] {
			t.Fatalf("expected %s before %s in boot order %v", pair[0], pair[1], bootOrder)
		}
	}

	// Introducing a dependency cycle causes TopoSort to return ErrCycleDetected
	_, _ = s.CreateEdge(ctx, model.Edge{ID: "e-cycle", SourceID: "postgres", TargetID: "api-gateway", Relation: "DEPENDS_ON"})
	if _, err := TopoSort(ctx, s, ids, model.DirectionIn, "DEPENDS_ON"); !errors.Is(err, ErrCycleDetected) {
		t.Fatalf("expected ErrCycleDetected, got %v", err)
	}
}
