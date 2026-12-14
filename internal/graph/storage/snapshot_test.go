package storage

import (
	"context"
	"errors"
	"testing"

	"meshgraph/internal/graph/model"
)

func TestSnapshotIsolationAndLifecycle(t *testing.T) {
	stores := []struct {
		name string
		open func(t *testing.T) Store
	}{
		{
			name: "MemoryStore",
			open: func(t *testing.T) Store {
				s := NewMemoryStore()
				t.Cleanup(func() { _ = s.Close() })
				return s
			},
		},
		{
			name: "PebbleStore",
			open: func(t *testing.T) Store {
				s, err := OpenPebbleStore(t.TempDir(), false)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				return s
			},
		},
	}

	for _, tc := range stores {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := tc.open(t)

			// Seed initial state before taking snapshot.
			_, _ = s.CreateVertex(ctx, model.Vertex{
				ID: "postgres", Label: "Database", Properties: map[string]string{"status": "HEALTHY"},
			})
			_, _ = s.CreateVertex(ctx, model.Vertex{
				ID: "auth", Label: "Service", Properties: map[string]string{"status": "HEALTHY"},
			})
			_, _ = s.CreateEdge(ctx, model.Edge{
				ID: "e1", SourceID: "auth", TargetID: "postgres", Relation: "DEPENDS_ON",
			})

			snap, err := s.NewSnapshot()
			if err != nil {
				t.Fatalf("NewSnapshot: %v", err)
			}
			defer snap.Close()

			// Mutate live store aggressively after snapshot is pinned.
			_, _ = s.UpdateVertex(ctx, model.Vertex{
				ID: "postgres", Label: "Database", Properties: map[string]string{"status": "UNAVAILABLE"},
			})
			_, _ = s.CreateVertex(ctx, model.Vertex{
				ID: "new-svc", Label: "Service", Properties: map[string]string{"status": "HEALTHY"},
			})
			_ = s.DeleteVertex(ctx, "auth")

			// Snapshot must still reflect the exact cut at version 3.
			if ver, err := snap.GraphVersion(ctx); err != nil || ver != 3 {
				t.Fatalf("snapshot version = %d, want 3 (err=%v)", ver, err)
			}
			pg, err := snap.GetVertex(ctx, "postgres")
			if err != nil || pg.Properties["status"] != "HEALTHY" {
				t.Fatalf("snapshot saw post-snapshot update: %+v (err=%v)", pg, err)
			}
			if _, err := snap.GetVertex(ctx, "auth"); err != nil {
				t.Fatalf("snapshot lost deleted vertex auth: %v", err)
			}
			if _, err := snap.GetVertex(ctx, "new-svc"); !errors.Is(err, model.ErrVertexNotFound) {
				t.Fatalf("snapshot saw post-snapshot vertex new-svc: err=%v", err)
			}
			svcs, err := snap.FindByLabel(ctx, "Service")
			if err != nil || len(svcs) != 1 || svcs[0].ID != "auth" {
				t.Fatalf("snapshot FindByLabel = %+v, want [auth] (err=%v)", svcs, err)
			}
			inEdges, err := snap.GetNeighbors(ctx, "postgres", model.DirectionIn, "DEPENDS_ON")
			if err != nil || len(inEdges) != 1 || inEdges[0].ID != "e1" {
				t.Fatalf("snapshot GetNeighbors = %+v, want [e1] (err=%v)", inEdges, err)
			}

			// Close is idempotent; reads after Close must fail with ErrSnapshotClosed.
			if err := snap.Close(); err != nil {
				t.Fatalf("first snap.Close(): %v", err)
			}
			if err := snap.Close(); err != nil {
				t.Fatalf("second snap.Close(): %v", err)
			}
			if _, err := snap.GetVertex(ctx, "postgres"); !errors.Is(err, ErrSnapshotClosed) {
				t.Fatalf("expected ErrSnapshotClosed, got %v", err)
			}
		})
	}
}
