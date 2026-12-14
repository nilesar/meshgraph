package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble"

	"meshgraph/internal/graph/model"
)

// kvReader is satisfied by both *pebble.DB and *pebble.Snapshot.
type kvReader interface {
	Get(key []byte) (value []byte, closer io.Closer, err error)
	NewIter(o *pebble.IterOptions) (*pebble.Iterator, error)
}

var (
	_ Snapshot = (*pebbleSnapshot)(nil)
	_ Snapshot = (*memorySnapshot)(nil)
)

// --- Pebble MVCC Snapshot ---

type pebbleSnapshot struct {
	mu      sync.RWMutex
	snap    *pebble.Snapshot
	version int64
}

// NewSnapshot creates an MVCC read-only snapshot pinned at the current graph version.
func (p *PebbleStore) NewSnapshot() (Snapshot, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.db == nil {
		return nil, os.ErrClosed
	}

	return &pebbleSnapshot{
		snap:    p.db.NewSnapshot(),
		version: p.version,
	}, nil
}

func (s *pebbleSnapshot) GetVertex(ctx context.Context, id string) (model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return model.Vertex{}, err
	}
	if !isValidID(id) {
		return model.Vertex{}, model.ErrInvalidInput
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snap == nil {
		return model.Vertex{}, ErrSnapshotClosed
	}
	return getVertexFromKV(s.snap, id)
}

func (s *pebbleSnapshot) GetEdge(ctx context.Context, id string) (model.Edge, error) {
	if err := ctx.Err(); err != nil {
		return model.Edge{}, err
	}
	if !isValidID(id) {
		return model.Edge{}, model.ErrInvalidInput
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snap == nil {
		return model.Edge{}, ErrSnapshotClosed
	}
	return getEdgeFromKV(s.snap, id)
}

func (s *pebbleSnapshot) GetNeighbors(ctx context.Context, vertexID string, dir model.Direction, relation string) ([]model.Edge, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !isValidID(vertexID) {
		return nil, model.ErrInvalidInput
	}
	if dir != model.DirectionOut && dir != model.DirectionIn && dir != model.DirectionBoth {
		return nil, model.ErrInvalidInput
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snap == nil {
		return nil, ErrSnapshotClosed
	}
	return getNeighborsFromKV(s.snap, vertexID, dir, relation)
}

func (s *pebbleSnapshot) FindByLabel(ctx context.Context, label string) ([]model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !isValidID(label) {
		return nil, model.ErrInvalidInput
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snap == nil {
		return nil, ErrSnapshotClosed
	}
	return findVerticesByPrefixFromKV(s.snap, labelPrefix(label))
}

func (s *pebbleSnapshot) FindByProperty(ctx context.Context, key, value string) ([]model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !isValidID(key) || strings.ContainsRune(value, '\x00') {
		return nil, model.ErrInvalidInput
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snap == nil {
		return nil, ErrSnapshotClosed
	}
	return findVerticesByPrefixFromKV(s.snap, propPrefix(key, value))
}

func (s *pebbleSnapshot) GraphVersion(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snap == nil {
		return 0, ErrSnapshotClosed
	}
	return s.version, nil
}

func (s *pebbleSnapshot) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap == nil {
		return nil
	}
	err := s.snap.Close()
	s.snap = nil
	return err
}

// --- Shared Pebble KV Read Helpers ---

func keyExistsInKV(r kvReader, key []byte) (bool, error) {
	_, closer, err := r.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_ = closer.Close()
	return true, nil
}

func getVertexFromKV(r kvReader, id string) (model.Vertex, error) {
	val, closer, err := r.Get(vertexKey(id))
	if errors.Is(err, pebble.ErrNotFound) {
		return model.Vertex{}, model.ErrVertexNotFound
	}
	if err != nil {
		return model.Vertex{}, err
	}

	var v model.Vertex
	unmarshalErr := json.Unmarshal(val, &v)
	_ = closer.Close()
	if unmarshalErr != nil {
		return model.Vertex{}, fmt.Errorf("unmarshal vertex %s: %w", id, unmarshalErr)
	}
	return cloneVertex(v), nil
}

func getEdgeFromKV(r kvReader, id string) (model.Edge, error) {
	val, closer, err := r.Get(edgeKey(id))
	if errors.Is(err, pebble.ErrNotFound) {
		return model.Edge{}, model.ErrEdgeNotFound
	}
	if err != nil {
		return model.Edge{}, err
	}

	var e model.Edge
	unmarshalErr := json.Unmarshal(val, &e)
	_ = closer.Close()
	if unmarshalErr != nil {
		return model.Edge{}, fmt.Errorf("unmarshal edge %s: %w", id, unmarshalErr)
	}
	return cloneEdge(e), nil
}

func scanTrailingIDsFromKV(r kvReader, prefix []byte) ([]string, error) {
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: prefixUpperBound(prefix),
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var ids []string
	for iter.First(); iter.Valid(); iter.Next() {
		ids = append(ids, extractTrailingID(iter.Key(), prefix))
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	return ids, nil
}

func getNeighborsFromKV(r kvReader, vertexID string, dir model.Direction, relation string) ([]model.Edge, error) {
	exists, err := keyExistsInKV(r, vertexKey(vertexID))
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, model.ErrVertexNotFound
	}

	var edgeIDs []string
	if dir == model.DirectionOut || dir == model.DirectionBoth {
		outIDs, err := scanTrailingIDsFromKV(r, outAdjPrefix(vertexID))
		if err != nil {
			return nil, err
		}
		edgeIDs = append(edgeIDs, outIDs...)
	}
	if dir == model.DirectionIn || dir == model.DirectionBoth {
		inIDs, err := scanTrailingIDsFromKV(r, inAdjPrefix(vertexID))
		if err != nil {
			return nil, err
		}
		edgeIDs = append(edgeIDs, inIDs...)
	}

	var seen map[string]struct{}
	if dir == model.DirectionBoth {
		seen = make(map[string]struct{}, len(edgeIDs))
	}

	var result []model.Edge
	for _, edgeID := range edgeIDs {
		if seen != nil {
			if _, dup := seen[edgeID]; dup {
				continue
			}
			seen[edgeID] = struct{}{}
		}
		e, err := getEdgeFromKV(r, edgeID)
		if err != nil {
			return nil, err
		}
		if relation != "" && e.Relation != relation {
			continue
		}
		result = append(result, e)
	}

	slices.SortFunc(result, func(a, b model.Edge) int {
		return strings.Compare(a.ID, b.ID)
	})
	return result, nil
}

func findVerticesByPrefixFromKV(r kvReader, prefix []byte) ([]model.Vertex, error) {
	ids, err := scanTrailingIDsFromKV(r, prefix)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}

	result := make([]model.Vertex, 0, len(ids))
	for _, id := range ids {
		v, err := getVertexFromKV(r, id)
		if err != nil {
			return nil, err
		}
		result = append(result, v)
	}
	return result, nil
}

// --- MemoryStore Snapshot ---

type memorySnapshot struct {
	mu     sync.RWMutex
	frozen *MemoryStore
}

// NewSnapshot returns an isolated deep copy of MemoryStore at the current version.
func (m *MemoryStore) NewSnapshot() (Snapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	cp := &MemoryStore{
		version:  m.version,
		vertices: make(map[string]model.Vertex, len(m.vertices)),
		edges:    make(map[string]model.Edge, len(m.edges)),
		outEdges: cloneStringSetMap(m.outEdges),
		inEdges:  cloneStringSetMap(m.inEdges),
		labelIdx: cloneStringSetMap(m.labelIdx),
		propIdx:  make(map[propPair]map[string]struct{}, len(m.propIdx)),
	}
	for id, v := range m.vertices {
		cp.vertices[id] = cloneVertex(v)
	}
	for id, e := range m.edges {
		cp.edges[id] = cloneEdge(e)
	}
	for pair, set := range m.propIdx {
		cp.propIdx[pair] = maps.Clone(set)
	}

	return &memorySnapshot{frozen: cp}, nil
}

func cloneStringSetMap(src map[string]map[string]struct{}) map[string]map[string]struct{} {
	dst := make(map[string]map[string]struct{}, len(src))
	for k, set := range src {
		dst[k] = maps.Clone(set)
	}
	return dst
}

func (s *memorySnapshot) GetVertex(ctx context.Context, id string) (model.Vertex, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.frozen == nil {
		return model.Vertex{}, ErrSnapshotClosed
	}
	return s.frozen.GetVertex(ctx, id)
}

func (s *memorySnapshot) GetEdge(ctx context.Context, id string) (model.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.frozen == nil {
		return model.Edge{}, ErrSnapshotClosed
	}
	return s.frozen.GetEdge(ctx, id)
}

func (s *memorySnapshot) GetNeighbors(ctx context.Context, vertexID string, dir model.Direction, relation string) ([]model.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.frozen == nil {
		return nil, ErrSnapshotClosed
	}
	return s.frozen.GetNeighbors(ctx, vertexID, dir, relation)
}

func (s *memorySnapshot) FindByLabel(ctx context.Context, label string) ([]model.Vertex, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.frozen == nil {
		return nil, ErrSnapshotClosed
	}
	return s.frozen.FindByLabel(ctx, label)
}

func (s *memorySnapshot) FindByProperty(ctx context.Context, key, value string) ([]model.Vertex, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.frozen == nil {
		return nil, ErrSnapshotClosed
	}
	return s.frozen.FindByProperty(ctx, key, value)
}

func (s *memorySnapshot) GraphVersion(ctx context.Context) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.frozen == nil {
		return 0, ErrSnapshotClosed
	}
	return s.frozen.GraphVersion(ctx)
}

func (s *memorySnapshot) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frozen = nil
	return nil
}
