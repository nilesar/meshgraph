package storage

import (
	"context"
	"os"
	"testing"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/wal"
)

func TestSecondaryIndexes(t *testing.T) {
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

			seed := []model.Vertex{
				{ID: "postgres", Label: "Database", Properties: map[string]string{"status": "UNAVAILABLE", "tier": "core"}},
				{ID: "redis", Label: "Cache", Properties: map[string]string{"status": "HEALTHY", "tier": "core"}},
				{ID: "auth", Label: "Service", Properties: map[string]string{"status": "DEGRADED", "tier": "edge"}},
				{ID: "payment", Label: "Service", Properties: map[string]string{"status": "HEALTHY", "tier": "edge"}},
			}
			for _, v := range seed {
				if _, err := s.CreateVertex(ctx, v); err != nil {
					t.Fatal(err)
				}
			}

			// FindByLabel returns sorted matches
			svcs, err := s.FindByLabel(ctx, "Service")
			if err != nil || len(svcs) != 2 || svcs[0].ID != "auth" || svcs[1].ID != "payment" {
				t.Fatalf("FindByLabel(Service) = %+v, err=%v", svcs, err)
			}

			// FindByProperty returns sorted matches
			core, err := s.FindByProperty(ctx, "tier", "core")
			if err != nil || len(core) != 2 || core[0].ID != "postgres" || core[1].ID != "redis" {
				t.Fatalf("FindByProperty(tier=core) = %+v, err=%v", core, err)
			}

			// UpdateVertex must remove stale label & property index entries
			if _, err := s.UpdateVertex(ctx, model.Vertex{
				ID:         "postgres",
				Label:      "PrimaryDB",
				Properties: map[string]string{"status": "HEALTHY"},
			}); err != nil {
				t.Fatal(err)
			}

			if oldDBs, err := s.FindByLabel(ctx, "Database"); err != nil || len(oldDBs) != 0 {
				t.Fatalf("stale label index survived update: %+v (err=%v)", oldDBs, err)
			}
			if oldDown, err := s.FindByProperty(ctx, "status", "UNAVAILABLE"); err != nil || len(oldDown) != 0 {
				t.Fatalf("stale property index survived update: %+v (err=%v)", oldDown, err)
			}
			if newDBs, err := s.FindByLabel(ctx, "PrimaryDB"); err != nil || len(newDBs) != 1 || newDBs[0].ID != "postgres" {
				t.Fatalf("updated label index missing postgres: %+v (err=%v)", newDBs, err)
			}

			// DeleteVertex must remove all index entries for that vertex
			if err := s.DeleteVertex(ctx, "auth"); err != nil {
				t.Fatal(err)
			}
			if remaining, err := s.FindByLabel(ctx, "Service"); err != nil || len(remaining) != 1 || remaining[0].ID != "payment" {
				t.Fatalf("deleted vertex lingered in label index: %+v (err=%v)", remaining, err)
			}
			if deg, err := s.FindByProperty(ctx, "status", "DEGRADED"); err != nil || len(deg) != 0 {
				t.Fatalf("deleted vertex lingered in property index: %+v (err=%v)", deg, err)
			}
		})
	}
}

func TestPebbleWALReplayMatchesStateAfterTornTail(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	ps, err := OpenPebbleStore(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	walPath := ps.WALPath()

	// Apply a realistic mix of creates, updates, edges, and deletes.
	_, _ = ps.CreateVertex(ctx, model.Vertex{ID: "postgres", Label: "Database", Properties: map[string]string{"status": "HEALTHY"}})
	_, _ = ps.CreateVertex(ctx, model.Vertex{ID: "auth", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}})
	_, _ = ps.CreateVertex(ctx, model.Vertex{ID: "temp", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}})
	_, _ = ps.CreateEdge(ctx, model.Edge{ID: "e1", SourceID: "auth", TargetID: "postgres", Relation: "DEPENDS_ON"})
	_, _ = ps.CreateEdge(ctx, model.Edge{ID: "e2", SourceID: "temp", TargetID: "postgres", Relation: "DEPENDS_ON"})
	_, _ = ps.UpdateVertex(ctx, model.Vertex{ID: "postgres", Label: "Database", Properties: map[string]string{"status": "UNAVAILABLE"}})
	_ = ps.DeleteEdge(ctx, "e2")
	_ = ps.DeleteVertex(ctx, "temp")

	wantVer, err := ps.GraphVersion(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := ps.Close(); err != nil {
		t.Fatal(err)
	}

	// Append 7 garbage bytes to simulate a torn write during a crash.
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0x00, 0x00, 0x00, 0x20, 0xDE, 0xAD, 0xBE})
	_ = f.Close()

	// Recover WAL into a brand-new MemoryStore.
	replayed := NewMemoryStore()
	defer replayed.Close()

	if _, err := wal.Recover(walPath, func(rec wal.Record) error {
		return wal.Apply(ctx, replayed, rec)
	}); err != nil {
		t.Fatalf("wal.Recover failed: %v", err)
	}

	gotVer, err := replayed.GraphVersion(ctx)
	if err != nil || gotVer != wantVer {
		t.Fatalf("replayed GraphVersion = %d, want %d (err=%v)", gotVer, wantVer, err)
	}

	pg, err := replayed.GetVertex(ctx, "postgres")
	if err != nil || pg.Properties["status"] != "UNAVAILABLE" {
		t.Fatalf("replayed postgres = %+v, err=%v", pg, err)
	}

	unavail, err := replayed.FindByProperty(ctx, "status", "UNAVAILABLE")
	if err != nil || len(unavail) != 1 || unavail[0].ID != "postgres" {
		t.Fatalf("replayed FindByProperty(UNAVAILABLE) = %+v, err=%v", unavail, err)
	}

	inEdges, err := replayed.GetNeighbors(ctx, "postgres", model.DirectionIn, "DEPENDS_ON")
	if err != nil || len(inEdges) != 1 || inEdges[0].ID != "e1" {
		t.Fatalf("replayed GetNeighbors(postgres) = %+v, err=%v", inEdges, err)
	}
}
