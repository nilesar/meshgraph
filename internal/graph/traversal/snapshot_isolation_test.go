package traversal

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/storage"
)

func TestConcurrentMutationsDoNotCorruptSnapshotBFS(t *testing.T) {
	engines := []struct {
		name string
		open func(t *testing.T) storage.Store
	}{
		{
			name: "MemoryStore",
			open: func(t *testing.T) storage.Store {
				s := storage.NewMemoryStore()
				t.Cleanup(func() { _ = s.Close() })
				return s
			},
		},
		{
			name: "PebbleStore",
			open: func(t *testing.T) storage.Store {
				s, err := storage.OpenPebbleStore(t.TempDir(), false)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				return s
			},
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			ctx := context.Background()
			store := eng.open(t)
			seedClusterTopology(t, store)

			snap, err := store.NewSnapshot()
			if err != nil {
				t.Fatalf("NewSnapshot: %v", err)
			}
			defer snap.Close()

			baselineVer, err := snap.GraphVersion(ctx)
			if err != nil {
				t.Fatal(err)
			}
			baselineBlast, err := BlastRadius(ctx, snap, "postgres", 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(baselineBlast) != 3 {
				t.Fatalf("expected 3 baseline vertices in postgres blast radius, got %d", len(baselineBlast))
			}

			const totalMutations = 1000
			var wg sync.WaitGroup
			writeDone := make(chan struct{})
			errCh := make(chan error, 2)

			// Writer goroutine executes 1,000 mutations touching postgres's neighborhood.
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer close(writeDone)
				for i := 0; i < totalMutations/2; i++ {
					vid := fmt.Sprintf("ephemeral-svc-%d", i)
					eid := fmt.Sprintf("ephemeral-edge-%d", i)
					if _, err := store.CreateVertex(ctx, model.Vertex{
						ID:    vid,
						Label: "Service",
					}); err != nil {
						errCh <- fmt.Errorf("writer CreateVertex %d: %w", i, err)
						return
					}
					if _, err := store.CreateEdge(ctx, model.Edge{
						ID:       eid,
						SourceID: vid,
						TargetID: "postgres",
						Relation: "DEPENDS_ON",
					}); err != nil {
						errCh <- fmt.Errorf("writer CreateEdge %d: %w", i, err)
						return
					}
				}
			}()

			// Reader goroutine continuously runs BFS against the frozen snapshot
			// until all 1,000 writes finish (minimum 50 traversals).
			wg.Add(1)
			go func() {
				defer wg.Done()
				runs := 0
				for {
					ver, err := snap.GraphVersion(ctx)
					if err != nil {
						errCh <- fmt.Errorf("reader GraphVersion: %w", err)
						return
					}
					if ver != baselineVer {
						errCh <- fmt.Errorf("snapshot version drifted: got %d, want %d", ver, baselineVer)
						return
					}

					got, err := BlastRadius(ctx, snap, "postgres", 0)
					if err != nil {
						errCh <- fmt.Errorf("reader BlastRadius: %w", err)
						return
					}
					if !slices.Equal(got, baselineBlast) {
						errCh <- fmt.Errorf("snapshot BFS corrupted on run %d: got %d vertices (%+v), want %d",
							runs, len(got), got, len(baselineBlast))
						return
					}

					runs++
					select {
					case <-writeDone:
						if runs >= 50 {
							return
						}
					default:
					}
				}
			}()

			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatal(err)
			}

			// Live store advanced by exactly 1,000 mutations; live BFS sees all 500 new dependents.
			liveVer, err := store.GraphVersion(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if liveVer != baselineVer+totalMutations {
				t.Fatalf("live GraphVersion = %d, want %d", liveVer, baselineVer+totalMutations)
			}
			liveBlast, err := BlastRadius(ctx, store, "postgres", 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(liveBlast) != len(baselineBlast)+totalMutations/2 {
				t.Fatalf("live BlastRadius count = %d, want %d", len(liveBlast), len(baselineBlast)+totalMutations/2)
			}
		})
	}
}
