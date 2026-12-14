package storage

import (
	"context"
	"errors"

	"meshgraph/internal/graph/model"
)

// ErrSnapshotClosed is returned when reading from a Snapshot after Close().
var ErrSnapshotClosed = errors.New("snapshot closed")

// Reader defines the read-only graph query contract shared by live stores
// and frozen point-in-time snapshots.
type Reader interface {
	GetVertex(ctx context.Context, id string) (model.Vertex, error)
	GetEdge(ctx context.Context, id string) (model.Edge, error)

	// GetNeighbors returns incident edges for vertexID in the given direction.
	// If relation is non-empty, only edges with matching Relation are returned.
	GetNeighbors(ctx context.Context, vertexID string, dir model.Direction, relation string) ([]model.Edge, error)

	// Secondary index lookups, returning vertices sorted lexicographically by ID.
	FindByLabel(ctx context.Context, label string) ([]model.Vertex, error)
	FindByProperty(ctx context.Context, key, value string) ([]model.Vertex, error)

	GraphVersion(ctx context.Context) (int64, error)
}

// Snapshot is an isolated, point-in-time read view of the graph.
// Callers MUST call Close() when done so underlying LSM resources can be reclaimed.
type Snapshot interface {
	Reader
	Close() error
}

// Store defines the full read/write persistence contract shared by
// MemoryStore and PebbleStore.
type Store interface {
	Reader

	CreateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error)
	UpdateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error)
	DeleteVertex(ctx context.Context, id string) error

	CreateEdge(ctx context.Context, e model.Edge) (model.Edge, error)
	DeleteEdge(ctx context.Context, id string) error

	NewSnapshot() (Snapshot, error)
	Close() error
}
