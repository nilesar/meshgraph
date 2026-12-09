package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"meshgraph/internal/graph/model"
)

func TestMemoryStore(t *testing.T) {
	runStoreSuite(t, func(t *testing.T) Store {
		s := NewMemoryStore()
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

// runStoreSuite verifies every invariant required by the Store contract.
func runStoreSuite(t *testing.T, newStore func(t *testing.T) Store) {
	t.Helper()

	t.Run("VertexCRUDAndValidation", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		// Invalid inputs
		if _, err := s.CreateVertex(ctx, model.Vertex{ID: ""}); !errors.Is(err, model.ErrInvalidInput) {
			t.Fatalf("expected ErrInvalidInput for empty ID, got %v", err)
		}
		if _, err := s.CreateVertex(ctx, model.Vertex{ID: "bad\x00id"}); !errors.Is(err, model.ErrInvalidInput) {
			t.Fatalf("expected ErrInvalidInput for null byte ID, got %v", err)
		}

		// Create
		created, err := s.CreateVertex(ctx, model.Vertex{
			ID:         "postgres",
			Label:      "Database",
			Properties: map[string]string{"status": "HEALTHY"},
		})
		if err != nil {
			t.Fatalf("CreateVertex failed: %v", err)
		}
		if created.Version != 1 {
			t.Fatalf("expected version 1, got %d", created.Version)
		}

		// Duplicate create
		if _, err := s.CreateVertex(ctx, model.Vertex{ID: "postgres"}); !errors.Is(err, model.ErrVertexExists) {
			t.Fatalf("expected ErrVertexExists, got %v", err)
		}

		// Get
		got, err := s.GetVertex(ctx, "postgres")
		if err != nil {
			t.Fatalf("GetVertex failed: %v", err)
		}
		if got.Label != "Database" || got.Properties["status"] != "HEALTHY" {
			t.Fatalf("unexpected vertex data: %+v", got)
		}

		// Update
		updated, err := s.UpdateVertex(ctx, model.Vertex{
			ID:         "postgres",
			Label:      "PrimaryDB",
			Properties: map[string]string{"status": "DEGRADED"},
		})
		if err != nil {
			t.Fatalf("UpdateVertex failed: %v", err)
		}
		if updated.Version != 2 || updated.Properties["status"] != "DEGRADED" {
			t.Fatalf("unexpected updated vertex: %+v", updated)
		}

		// Update missing vertex
		if _, err := s.UpdateVertex(ctx, model.Vertex{ID: "missing"}); !errors.Is(err, model.ErrVertexNotFound) {
			t.Fatalf("expected ErrVertexNotFound, got %v", err)
		}

		// Delete
		if err := s.DeleteVertex(ctx, "postgres"); err != nil {
			t.Fatalf("DeleteVertex failed: %v", err)
		}
		if _, err := s.GetVertex(ctx, "postgres"); !errors.Is(err, model.ErrVertexNotFound) {
			t.Fatalf("expected ErrVertexNotFound after delete, got %v", err)
		}
	})

	t.Run("PropertiesCloningIsolation", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		props := map[string]string{"status": "HEALTHY"}
		v, err := s.CreateVertex(ctx, model.Vertex{ID: "auth", Label: "Service", Properties: props})
		if err != nil {
			t.Fatalf("CreateVertex failed: %v", err)
		}

		// Mutate both the input map and the returned map
		props["status"] = "MUTATED_INPUT"
		v.Properties["status"] = "MUTATED_RETURN"

		fresh, err := s.GetVertex(ctx, "auth")
		if err != nil {
			t.Fatalf("GetVertex failed: %v", err)
		}
		if fresh.Properties["status"] != "HEALTHY" {
			t.Fatalf("internal map was corrupted by caller mutation: %+v", fresh.Properties)
		}
	})

	t.Run("EdgeCRUDAndMissingEndpoints", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		if _, err := s.CreateVertex(ctx, model.Vertex{ID: "auth", Label: "Service"}); err != nil {
			t.Fatal(err)
		}

		// Missing target endpoint
		_, err := s.CreateEdge(ctx, model.Edge{
			ID: "e1", SourceID: "auth", TargetID: "postgres", Relation: "DEPENDS_ON",
		})
		if !errors.Is(err, model.ErrVertexNotFound) {
			t.Fatalf("expected ErrVertexNotFound for missing target, got %v", err)
		}

		// Create target, then create edge
		if _, err := s.CreateVertex(ctx, model.Vertex{ID: "postgres", Label: "Database"}); err != nil {
			t.Fatal(err)
		}
		edge, err := s.CreateEdge(ctx, model.Edge{
			ID: "e1", SourceID: "auth", TargetID: "postgres", Relation: "DEPENDS_ON",
			Properties: map[string]string{"critical": "true"},
		})
		if err != nil {
			t.Fatalf("CreateEdge failed: %v", err)
		}
		if edge.ID != "e1" || edge.Properties["critical"] != "true" {
			t.Fatalf("unexpected edge: %+v", edge)
		}

		// Duplicate edge
		_, err = s.CreateEdge(ctx, model.Edge{
			ID: "e1", SourceID: "auth", TargetID: "postgres", Relation: "DEPENDS_ON",
		})
		if !errors.Is(err, model.ErrEdgeExists) {
			t.Fatalf("expected ErrEdgeExists, got %v", err)
		}

		// Get & Delete edge
		if _, err := s.GetEdge(ctx, "e1"); err != nil {
			t.Fatalf("GetEdge failed: %v", err)
		}
		if err := s.DeleteEdge(ctx, "e1"); err != nil {
			t.Fatalf("DeleteEdge failed: %v", err)
		}
		if _, err := s.GetEdge(ctx, "e1"); !errors.Is(err, model.ErrEdgeNotFound) {
			t.Fatalf("expected ErrEdgeNotFound after delete, got %v", err)
		}
	})

	t.Run("GetNeighborsFilteringAndSelfLoop", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		for _, id := range []string{"gw", "auth", "pg"} {
			if _, err := s.CreateVertex(ctx, model.Vertex{ID: id, Label: "Service"}); err != nil {
				t.Fatal(err)
			}
		}

		edges := []model.Edge{
			{ID: "e1", SourceID: "gw", TargetID: "auth", Relation: "DEPENDS_ON"},
			{ID: "e2", SourceID: "auth", TargetID: "pg", Relation: "DEPENDS_ON"},
			{ID: "e3", SourceID: "auth", TargetID: "pg", Relation: "METRICS_TO"},
			{ID: "e4", SourceID: "auth", TargetID: "auth", Relation: "SELF_CHECK"},
		}
		for _, e := range edges {
			if _, err := s.CreateEdge(ctx, e); err != nil {
				t.Fatal(err)
			}
		}

		tests := []struct {
			name     string
			dir      model.Direction
			relation string
			wantIDs  []string
		}{
			{"OutAll", model.DirectionOut, "", []string{"e2", "e3", "e4"}},
			{"OutFiltered", model.DirectionOut, "DEPENDS_ON", []string{"e2"}},
			{"InAll", model.DirectionIn, "", []string{"e1", "e4"}},
			{"BothDedupSelfLoop", model.DirectionBoth, "", []string{"e1", "e2", "e3", "e4"}},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				got, err := s.GetNeighbors(ctx, "auth", tc.dir, tc.relation)
				if err != nil {
					t.Fatalf("GetNeighbors failed: %v", err)
				}
				if len(got) != len(tc.wantIDs) {
					t.Fatalf("got %d edges (%+v), want %v", len(got), got, tc.wantIDs)
				}
				for i, wantID := range tc.wantIDs {
					if got[i].ID != wantID {
						t.Fatalf("index %d: got edge %q, want %q", i, got[i].ID, wantID)
					}
				}
			})
		}
	})

	t.Run("CascadingDeleteVertex", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		for _, id := range []string{"A", "B", "C"} {
			if _, err := s.CreateVertex(ctx, model.Vertex{ID: id}); err != nil {
				t.Fatal(err)
			}
		}
		// Outgoing from A, incoming to A, and self-loop on A
		for _, e := range []model.Edge{
			{ID: "eAB", SourceID: "A", TargetID: "B", Relation: "DEPENDS_ON"},
			{ID: "eCA", SourceID: "C", TargetID: "A", Relation: "DEPENDS_ON"},
			{ID: "eAA", SourceID: "A", TargetID: "A", Relation: "SELF"},
		} {
			if _, err := s.CreateEdge(ctx, e); err != nil {
				t.Fatal(err)
			}
		}

		if err := s.DeleteVertex(ctx, "A"); err != nil {
			t.Fatalf("DeleteVertex(A) failed: %v", err)
		}

		// All incident edges must be gone
		for _, edgeID := range []string{"eAB", "eCA", "eAA"} {
			if _, err := s.GetEdge(ctx, edgeID); !errors.Is(err, model.ErrEdgeNotFound) {
				t.Fatalf("edge %s survived DeleteVertex(A): err=%v", edgeID, err)
			}
		}

		// Opposite endpoints must have zero dangling neighbor entries
		bIn, err := s.GetNeighbors(ctx, "B", model.DirectionIn, "")
		if err != nil || len(bIn) != 0 {
			t.Fatalf("expected 0 incoming edges on B, got %+v (err=%v)", bIn, err)
		}
		cOut, err := s.GetNeighbors(ctx, "C", model.DirectionOut, "")
		if err != nil || len(cOut) != 0 {
			t.Fatalf("expected 0 outgoing edges on C, got %+v (err=%v)", cOut, err)
		}
	})

	t.Run("VersionMonotonicity", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		v0, err := s.GraphVersion(ctx)
		if err != nil || v0 != 0 {
			t.Fatalf("expected initial version 0, got %d (err=%v)", v0, err)
		}

		// Failed mutation must NOT bump version
		_, _ = s.GetVertex(ctx, "nope")
		_ = s.DeleteVertex(ctx, "nope")
		if v, _ := s.GraphVersion(ctx); v != 0 {
			t.Fatalf("failed operations incremented version to %d", v)
		}

		// Successful mutations strictly increase version
		prev := v0
		checkBump := func(op string) {
			t.Helper()
			curr, err := s.GraphVersion(ctx)
			if err != nil {
				t.Fatalf("%s: GraphVersion error: %v", op, err)
			}
			if curr <= prev {
				t.Fatalf("%s: version did not increase: prev=%d curr=%d", op, prev, curr)
			}
			prev = curr
		}

		_, _ = s.CreateVertex(ctx, model.Vertex{ID: "v1"})
		checkBump("CreateVertex v1")
		_, _ = s.CreateVertex(ctx, model.Vertex{ID: "v2"})
		checkBump("CreateVertex v2")
		_, _ = s.UpdateVertex(ctx, model.Vertex{ID: "v1", Label: "Updated"})
		checkBump("UpdateVertex v1")
		_, _ = s.CreateEdge(ctx, model.Edge{ID: "e1", SourceID: "v1", TargetID: "v2", Relation: "R"})
		checkBump("CreateEdge e1")
		_ = s.DeleteEdge(ctx, "e1")
		checkBump("DeleteEdge e1")
		_ = s.DeleteVertex(ctx, "v1")
		checkBump("DeleteVertex v1")
	})

	t.Run("ConcurrentReadersAndWriters", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		// Seed a shared anchor vertex that readers and writers both touch
		if _, err := s.CreateVertex(ctx, model.Vertex{ID: "anchor", Label: "Core"}); err != nil {
			t.Fatal(err)
		}

		const (
			numWriters = 10
			numReaders = 10
			iterations = 50
		)

		var wg sync.WaitGroup
		errCh := make(chan error, numWriters+numReaders)

		// 10 writer goroutines
		for w := 0; w < numWriters; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for i := 0; i < iterations; i++ {
					vid := fmt.Sprintf("w%d-v%d", workerID, i)
					eid := fmt.Sprintf("w%d-e%d", workerID, i)

					if _, err := s.CreateVertex(ctx, model.Vertex{
						ID:         vid,
						Label:      "Service",
						Properties: map[string]string{"iter": fmt.Sprint(i)},
					}); err != nil {
						errCh <- fmt.Errorf("writer %d CreateVertex: %w", workerID, err)
						return
					}
					if _, err := s.CreateEdge(ctx, model.Edge{
						ID:       eid,
						SourceID: vid,
						TargetID: "anchor",
						Relation: "DEPENDS_ON",
					}); err != nil {
						errCh <- fmt.Errorf("writer %d CreateEdge: %w", workerID, err)
						return
					}
					if _, err := s.UpdateVertex(ctx, model.Vertex{
						ID:         vid,
						Label:      "Service",
						Properties: map[string]string{"iter": fmt.Sprint(i), "updated": "true"},
					}); err != nil {
						errCh <- fmt.Errorf("writer %d UpdateVertex: %w", workerID, err)
						return
					}
					if i%2 == 0 {
						if err := s.DeleteVertex(ctx, vid); err != nil {
							errCh <- fmt.Errorf("writer %d DeleteVertex: %w", workerID, err)
							return
						}
					}
				}
			}(w)
		}

		// 10 reader goroutines
		for r := 0; r < numReaders; r++ {
			wg.Add(1)
			go func(readerID int) {
				defer wg.Done()
				for i := 0; i < iterations; i++ {
					if _, err := s.GetVertex(ctx, "anchor"); err != nil {
						errCh <- fmt.Errorf("reader %d GetVertex: %w", readerID, err)
						return
					}
					if _, err := s.GetNeighbors(ctx, "anchor", model.DirectionIn, "DEPENDS_ON"); err != nil {
						errCh <- fmt.Errorf("reader %d GetNeighbors: %w", readerID, err)
						return
					}
					if _, err := s.GraphVersion(ctx); err != nil {
						errCh <- fmt.Errorf("reader %d GraphVersion: %w", readerID, err)
						return
					}
				}
			}(r)
		}

		wg.Wait()
		close(errCh)

		for err := range errCh {
			t.Fatal(err)
		}
	})
}