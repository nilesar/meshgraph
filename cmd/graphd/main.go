package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/storage"
	"meshgraph/internal/graph/traversal"
)

func main() {
	dataDir := flag.String("data", "/tmp/meshgraph-data", "directory for Pebble graph storage")
	flag.Parse()

	ctx := context.Background()
	store, err := storage.OpenPebbleStore(*dataDir, true)
	if err != nil {
		log.Fatalf("open pebble store: %v", err)
	}
	defer store.Close()

	serviceIDs := []string{
		"api-gateway", "auth", "postgres",
		"payment", "redis", "order", "notification",
	}

	ver, err := store.GraphVersion(ctx)
	if err != nil {
		log.Fatal(err)
	}

	if ver == 0 {
		fmt.Printf("Seeding fresh Pebble graph at %s...\n", *dataDir)
		services := []model.Vertex{
			{ID: "api-gateway", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}},
			{ID: "auth", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}},
			{ID: "postgres", Label: "Database", Properties: map[string]string{"status": "UNAVAILABLE"}},
			{ID: "payment", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}},
			{ID: "redis", Label: "Cache", Properties: map[string]string{"status": "HEALTHY"}},
			{ID: "order", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}},
			{ID: "notification", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}},
		}
		for _, svc := range services {
			if _, err := store.CreateVertex(ctx, svc); err != nil {
				log.Fatalf("create vertex %s: %v", svc.ID, err)
			}
		}

		deps := []model.Edge{
			{ID: "e1", SourceID: "api-gateway", TargetID: "auth", Relation: "DEPENDS_ON"},
			{ID: "e2", SourceID: "auth", TargetID: "postgres", Relation: "DEPENDS_ON"},
			{ID: "e3", SourceID: "payment", TargetID: "redis", Relation: "DEPENDS_ON"},
			{ID: "e4", SourceID: "order", TargetID: "payment", Relation: "DEPENDS_ON"},
			{ID: "e5", SourceID: "notification", TargetID: "order", Relation: "DEPENDS_ON"},
		}
		for _, d := range deps {
			if _, err := store.CreateEdge(ctx, d); err != nil {
				log.Fatalf("create edge %s: %v", d.ID, err)
			}
		}
		ver, _ = store.GraphVersion(ctx)
		fmt.Printf("Seeded graph to version %d.\n", ver)
	} else {
		fmt.Printf("Loaded existing Pebble graph from %s (version %d).\n", *dataDir, ver)
	}

	blast, err := traversal.BlastRadius(ctx, store, "postgres", 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Blast radius if postgres goes down:")
	for _, step := range blast {
		fmt.Printf("  [depth %d] %s (via %q)\n", step.Depth, step.VertexID, step.ViaEdgeID)
	}

	bootOrder, err := traversal.TopoSort(ctx, store, serviceIDs, model.DirectionIn, "DEPENDS_ON")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Safe infrastructure recovery order: %v\n", bootOrder)
}
