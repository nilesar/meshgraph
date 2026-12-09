package storage

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"

	"meshgraph/internal/graph/model"
)

// Compile-time check that *MemoryStore satisfies Store.
var _ Store = (*MemoryStore)(nil)

// MemoryStore is a thread-safe in-memory property graph engine.
type MemoryStore struct {
	mu       sync.RWMutex
	version  int64
	vertices map[string]model.Vertex
	edges    map[string]model.Edge
	outEdges map[string]map[string]struct{} // sourceVertexID -> set of edgeIDs
	inEdges  map[string]map[string]struct{} // targetVertexID -> set of edgeIDs
}

// NewMemoryStore initializes an empty in-memory graph store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		vertices: make(map[string]model.Vertex),
		edges:    make(map[string]model.Edge),
		outEdges: make(map[string]map[string]struct{}),
		inEdges:  make(map[string]map[string]struct{}),
	}
}

func (m *MemoryStore) CreateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return model.Vertex{}, err
	}
	if !isValidID(v.ID) {
		return model.Vertex{}, model.ErrInvalidInput
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.vertices[v.ID]; exists {
		return model.Vertex{}, model.ErrVertexExists
	}

	m.version++
	stored := model.Vertex{
		ID:         v.ID,
		Label:      v.Label,
		Properties: maps.Clone(v.Properties),
		Version:    m.version,
	}
	m.vertices[v.ID] = stored

	return cloneVertex(stored), nil
}

func (m *MemoryStore) GetVertex(ctx context.Context, id string) (model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return model.Vertex{}, err
	}
	if !isValidID(id) {
		return model.Vertex{}, model.ErrInvalidInput
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	v, exists := m.vertices[id]
	if !exists {
		return model.Vertex{}, model.ErrVertexNotFound
	}
	return cloneVertex(v), nil
}

func (m *MemoryStore) UpdateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return model.Vertex{}, err
	}
	if !isValidID(v.ID) {
		return model.Vertex{}, model.ErrInvalidInput
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.vertices[v.ID]; !exists {
		return model.Vertex{}, model.ErrVertexNotFound
	}

	m.version++
	stored := model.Vertex{
		ID:         v.ID,
		Label:      v.Label,
		Properties: maps.Clone(v.Properties),
		Version:    m.version,
	}
	m.vertices[v.ID] = stored

	return cloneVertex(stored), nil
}

func (m *MemoryStore) DeleteVertex(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !isValidID(id) {
		return model.ErrInvalidInput
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.vertices[id]; !exists {
		return model.ErrVertexNotFound
	}

	// 1. Delete all outgoing edges and remove them from target vertices' inEdges.
	//    If an edge is a self-loop (TargetID == id), this also removes it from inEdges[id].
	for edgeID := range m.outEdges[id] {
		e := m.edges[edgeID]
		removeAdj(m.inEdges, e.TargetID, edgeID)
		delete(m.edges, edgeID)
	}
	delete(m.outEdges, id)

	// 2. Delete all remaining incoming edges and remove them from source vertices' outEdges.
	for edgeID := range m.inEdges[id] {
		if e, ok := m.edges[edgeID]; ok {
			removeAdj(m.outEdges, e.SourceID, edgeID)
			delete(m.edges, edgeID)
		}
	}
	delete(m.inEdges, id)

	// 3. Delete the vertex and bump the graph version.
	delete(m.vertices, id)
	m.version++
	return nil
}

func (m *MemoryStore) CreateEdge(ctx context.Context, e model.Edge) (model.Edge, error) {
	if err := ctx.Err(); err != nil {
		return model.Edge{}, err
	}
	if !isValidID(e.ID) || !isValidID(e.SourceID) || !isValidID(e.TargetID) || e.Relation == "" {
		return model.Edge{}, model.ErrInvalidInput
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.edges[e.ID]; exists {
		return model.Edge{}, model.ErrEdgeExists
	}
	if _, ok := m.vertices[e.SourceID]; !ok {
		return model.Edge{}, model.ErrVertexNotFound
	}
	if _, ok := m.vertices[e.TargetID]; !ok {
		return model.Edge{}, model.ErrVertexNotFound
	}

	m.version++
	stored := model.Edge{
		ID:         e.ID,
		SourceID:   e.SourceID,
		TargetID:   e.TargetID,
		Relation:   e.Relation,
		Properties: maps.Clone(e.Properties),
		Version:    m.version,
	}
	m.edges[e.ID] = stored
	addAdj(m.outEdges, e.SourceID, e.ID)
	addAdj(m.inEdges, e.TargetID, e.ID)

	return cloneEdge(stored), nil
}

func (m *MemoryStore) GetEdge(ctx context.Context, id string) (model.Edge, error) {
	if err := ctx.Err(); err != nil {
		return model.Edge{}, err
	}
	if !isValidID(id) {
		return model.Edge{}, model.ErrInvalidInput
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	e, exists := m.edges[id]
	if !exists {
		return model.Edge{}, model.ErrEdgeNotFound
	}
	return cloneEdge(e), nil
}

func (m *MemoryStore) DeleteEdge(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !isValidID(id) {
		return model.ErrInvalidInput
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	e, exists := m.edges[id]
	if !exists {
		return model.ErrEdgeNotFound
	}

	removeAdj(m.outEdges, e.SourceID, id)
	removeAdj(m.inEdges, e.TargetID, id)
	delete(m.edges, id)
	m.version++
	return nil
}

func (m *MemoryStore) GetNeighbors(ctx context.Context, vertexID string, dir model.Direction, relation string) ([]model.Edge, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !isValidID(vertexID) {
		return nil, model.ErrInvalidInput
	}
	if dir != model.DirectionOut && dir != model.DirectionIn && dir != model.DirectionBoth {
		return nil, model.ErrInvalidInput
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists := m.vertices[vertexID]; !exists {
		return nil, model.ErrVertexNotFound
	}

	var result []model.Edge
	var seen map[string]struct{}
	if dir == model.DirectionBoth {
		seen = make(map[string]struct{})
	}

	collect := func(edgeSet map[string]struct{}) {
		for edgeID := range edgeSet {
			if seen != nil {
				if _, dup := seen[edgeID]; dup {
					continue
				}
				seen[edgeID] = struct{}{}
			}
			e := m.edges[edgeID]
			if relation != "" && e.Relation != relation {
				continue
			}
			result = append(result, cloneEdge(e))
		}
	}

	if dir == model.DirectionOut || dir == model.DirectionBoth {
		collect(m.outEdges[vertexID])
	}
	if dir == model.DirectionIn || dir == model.DirectionBoth {
		collect(m.inEdges[vertexID])
	}

	// Sort deterministically by edge ID so results match PebbleStore's lexicographic scans.
	slices.SortFunc(result, func(a, b model.Edge) int {
		return strings.Compare(a.ID, b.ID)
	})

	return result, nil
}

func (m *MemoryStore) GraphVersion(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.version, nil
}

func (m *MemoryStore) Close() error {
	return nil
}


func isValidID(id string) bool {
	return id != "" && !strings.ContainsRune(id, '\x00')
}

func addAdj(index map[string]map[string]struct{}, vertexID, edgeID string) {
	set, ok := index[vertexID]
	if !ok {
		set = make(map[string]struct{})
		index[vertexID] = set
	}
	set[edgeID] = struct{}{}
}

func removeAdj(index map[string]map[string]struct{}, vertexID, edgeID string) {
	set, ok := index[vertexID]
	if !ok {
		return
	}
	delete(set, edgeID)
	if len(set) == 0 {
		delete(index, vertexID)
	}
}

func cloneVertex(v model.Vertex) model.Vertex {
	v.Properties = maps.Clone(v.Properties)
	return v
}

func cloneEdge(e model.Edge) model.Edge {
	e.Properties = maps.Clone(e.Properties)
	return e
}