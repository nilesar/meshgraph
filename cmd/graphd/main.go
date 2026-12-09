package main

import (
	"context"
	"fmt"
	"log"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/storage"
)

func main() {
	ctx := context.Background()
	store := storage.NewMemoryStore()
	defer store.Close()

	services := []model.Vertex{
		{ID: "api-gateway", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}},
		{ID: "auth", Label: "Service", Properties: map[string]string{"status": "HEALTHY"}},
		{ID: "postgres", Label: "Database", Properties: map[string]string{"status": "HEALTHY"}},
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

	ver, err := store.GraphVersion(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("MeshGraph initialized at graph version %d\n", ver)

	dependents, err := store.GetNeighbors(ctx, "postgres", model.DirectionIn, "DEPENDS_ON")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Direct dependents of postgres:")
	for _, e := range dependents {
		fmt.Printf("  - %s --(%s)--> %s\n", e.SourceID, e.Relation, e.TargetID)
	}
}