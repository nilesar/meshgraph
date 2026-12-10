package storage

import (
	"context"
	"errors"
	"testing"

	"meshgraph/internal/graph/model"
)

func TestPebbleStore(t *testing.T) {
	runStoreSuite(t, func(t *testing.T) Store {
		s, err := OpenPebbleStore(t.TempDir(), false)
		if err != nil {
			t.Fatalf("OpenPebbleStore: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

func TestPebbleStorePersistenceAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Session 1: write topology and close DB cleanly.
	s1, err := OpenPebbleStore(dir, true)
	if err != nil {
		t.Fatalf("open session 1: %v", err)
	}

	if _, err := s1.CreateVertex(ctx, model.Vertex{
		ID:         "postgres",
		Label:      "Database",
		Properties: map[string]string{"status": "HEALTHY"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.CreateVertex(ctx, model.Vertex{
		ID:         "auth",
		Label:      "Service",
		Properties: map[string]string{"status": "HEALTHY"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.CreateEdge(ctx, model.Edge{
		ID:       "e1",
		SourceID: "auth",
		TargetID: "postgres",
		Relation: "DEPENDS_ON",
	}); err != nil {
		t.Fatal(err)
	}

	wantVer, err := s1.GraphVersion(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("close session 1: %v", err)
	}

	// Session 2: reopen same directory and verify all state + version counter.
	s2, err := OpenPebbleStore(dir, true)
	if err != nil {
		t.Fatalf("open session 2: %v", err)
	}
	defer s2.Close()

	gotVer, err := s2.GraphVersion(ctx)
	if err != nil || gotVer != wantVer {
		t.Fatalf("reopened GraphVersion = %d, want %d (err=%v)", gotVer, wantVer, err)
	}

	v, err := s2.GetVertex(ctx, "postgres")
	if err != nil || v.Properties["status"] != "HEALTHY" {
		t.Fatalf("reopened GetVertex(postgres) = %+v, err=%v", v, err)
	}

	inEdges, err := s2.GetNeighbors(ctx, "postgres", model.DirectionIn, "DEPENDS_ON")
	if err != nil || len(inEdges) != 1 || inEdges[0].ID != "e1" {
		t.Fatalf("reopened GetNeighbors(postgres) = %+v, err=%v", inEdges, err)
	}

	// Subsequent mutations must continue monotonically from wantVer.
	v3, err := s2.CreateVertex(ctx, model.Vertex{ID: "api-gateway", Label: "Service"})
	if err != nil {
		t.Fatal(err)
	}
	if v3.Version != wantVer+1 {
		t.Fatalf("post-restart version = %d, want %d", v3.Version, wantVer+1)
	}

	if _, err := s2.GetVertex(ctx, "does-not-exist"); !errors.Is(err, model.ErrVertexNotFound) {
		t.Fatalf("expected ErrVertexNotFound, got %v", err)
	}
}

func TestPebbleStorePrefixIsolation(t *testing.T) {
	ctx := context.Background()
	s, err := OpenPebbleStore(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for _, id := range []string{"auth", "auth-v2", "postgres", "redis"} {
		if _, err := s.CreateVertex(ctx, model.Vertex{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.CreateEdge(ctx, model.Edge{ID: "e1", SourceID: "auth", TargetID: "postgres", Relation: "DEPENDS_ON"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateEdge(ctx, model.Edge{ID: "e2", SourceID: "auth-v2", TargetID: "redis", Relation: "DEPENDS_ON"}); err != nil {
		t.Fatal(err)
	}

	// Scanning O\x00auth\x00 must return only e1 and never bleed into O\x00auth-v2\x00.
	out, err := s.GetNeighbors(ctx, "auth", model.DirectionOut, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].ID != "e1" {
		t.Fatalf("prefix scan leaked neighboring vertex keys: got %+v", out)
	}
}
