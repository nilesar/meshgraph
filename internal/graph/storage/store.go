package storage

import (
	"context"

	"meshgraph/internal/graph/model"
)

// Store defines the persistence contract shared by MemoryStore and PebbleStore.
type Store interface {
	CreateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error)
	GetVertex(ctx context.Context, id string) (model.Vertex, error)
	UpdateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error)
	DeleteVertex(ctx context.Context, id string) error

	CreateEdge(ctx context.Context, e model.Edge) (model.Edge, error)
	GetEdge(ctx context.Context, id string) (model.Edge, error)
	DeleteEdge(ctx context.Context, id string) error

	// GetNeighbors returns incident edges for vertexID in the given direction.
	// If relation is non-empty, only edges with matching Relation are returned.
	GetNeighbors(ctx context.Context, vertexID string, dir model.Direction, relation string) ([]model.Edge, error)

	// Secondary index lookups, returning vertices sorted lexicographically by ID.
	FindByLabel(ctx context.Context, label string) ([]model.Vertex, error)
	FindByProperty(ctx context.Context, key, value string) ([]model.Vertex, error)

	GraphVersion(ctx context.Context) (int64, error)
	Close() error
}
