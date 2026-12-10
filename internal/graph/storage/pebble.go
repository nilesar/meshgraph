package storage

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble"

	"meshgraph/internal/graph/model"
)

// Compile-time check that *PebbleStore satisfies Day 1's Store interface.
var _ Store = (*PebbleStore)(nil)

// PebbleStore is a durable, LSM-backed property graph storage engine.
type PebbleStore struct {
	mu        sync.RWMutex
	db        *pebble.DB
	writeOpts *pebble.WriteOptions
	version   int64
}

// OpenPebbleStore opens or initializes a Pebble graph database at dir.
// When syncWrites is true, every committed batch fsyncs its WAL entry to disk.
func OpenPebbleStore(dir string, syncWrites bool) (*PebbleStore, error) {
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		return nil, fmt.Errorf("open pebble at %s: %w", dir, err)
	}

	wOpts := pebble.NoSync
	if syncWrites {
		wOpts = pebble.Sync
	}

	ps := &PebbleStore{
		db:        db,
		writeOpts: wOpts,
	}

	ver, err := ps.loadVersion()
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	ps.version = ver
	return ps, nil
}

func (p *PebbleStore) loadVersion() (int64, error) {
	val, closer, err := p.db.Get(metaVersionKey())
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read graph version: %w", err)
	}
	defer closer.Close()

	if len(val) != 8 {
		return 0, fmt.Errorf("corrupt graph version length: %d", len(val))
	}
	return int64(binary.BigEndian.Uint64(val)), nil
}

func (p *PebbleStore) CreateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return model.Vertex{}, err
	}
	if !isValidID(v.ID) {
		return model.Vertex{}, model.ErrInvalidInput
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	exists, err := p.keyExists(vertexKey(v.ID))
	if err != nil {
		return model.Vertex{}, err
	}
	if exists {
		return model.Vertex{}, model.ErrVertexExists
	}

	nextVer := p.version + 1
	stored := model.Vertex{
		ID:         v.ID,
		Label:      v.Label,
		Properties: maps.Clone(v.Properties),
		Version:    nextVer,
	}

	raw, err := json.Marshal(stored)
	if err != nil {
		return model.Vertex{}, fmt.Errorf("marshal vertex: %w", err)
	}

	batch := p.db.NewBatch()
	defer batch.Close()

	if err := batch.Set(vertexKey(v.ID), raw, nil); err != nil {
		return model.Vertex{}, err
	}
	if err := setBatchVersion(batch, nextVer); err != nil {
		return model.Vertex{}, err
	}
	if err := batch.Commit(p.writeOpts); err != nil {
		return model.Vertex{}, err
	}

	p.version = nextVer
	return cloneVertex(stored), nil
}

func (p *PebbleStore) GetVertex(ctx context.Context, id string) (model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return model.Vertex{}, err
	}
	if !isValidID(id) {
		return model.Vertex{}, model.ErrInvalidInput
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.getVertexLocked(id)
}

func (p *PebbleStore) getVertexLocked(id string) (model.Vertex, error) {
	val, closer, err := p.db.Get(vertexKey(id))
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

func (p *PebbleStore) UpdateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return model.Vertex{}, err
	}
	if !isValidID(v.ID) {
		return model.Vertex{}, model.ErrInvalidInput
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	exists, err := p.keyExists(vertexKey(v.ID))
	if err != nil {
		return model.Vertex{}, err
	}
	if !exists {
		return model.Vertex{}, model.ErrVertexNotFound
	}

	nextVer := p.version + 1
	stored := model.Vertex{
		ID:         v.ID,
		Label:      v.Label,
		Properties: maps.Clone(v.Properties),
		Version:    nextVer,
	}

	raw, err := json.Marshal(stored)
	if err != nil {
		return model.Vertex{}, fmt.Errorf("marshal vertex: %w", err)
	}

	batch := p.db.NewBatch()
	defer batch.Close()

	if err := batch.Set(vertexKey(v.ID), raw, nil); err != nil {
		return model.Vertex{}, err
	}
	if err := setBatchVersion(batch, nextVer); err != nil {
		return model.Vertex{}, err
	}
	if err := batch.Commit(p.writeOpts); err != nil {
		return model.Vertex{}, err
	}

	p.version = nextVer
	return cloneVertex(stored), nil
}

func (p *PebbleStore) DeleteVertex(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !isValidID(id) {
		return model.ErrInvalidInput
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	exists, err := p.keyExists(vertexKey(id))
	if err != nil {
		return err
	}
	if !exists {
		return model.ErrVertexNotFound
	}

	batch := p.db.NewBatch()
	defer batch.Close()

	deletedEdges := make(map[string]struct{})

	// 1. Delete all outgoing edges and their reverse entries on target vertices.
	//    Self-loops (TargetID == id) are recorded in deletedEdges so step 2 skips them.
	outIDs, err := p.scanAdjIDsLocked(outAdjPrefix(id))
	if err != nil {
		return err
	}
	for _, edgeID := range outIDs {
		e, err := p.getEdgeLocked(edgeID)
		if err != nil {
			return err
		}
		if err := batch.Delete(edgeKey(edgeID), nil); err != nil {
			return err
		}
		if err := batch.Delete(outAdjKey(id, edgeID), nil); err != nil {
			return err
		}
		if err := batch.Delete(inAdjKey(e.TargetID, edgeID), nil); err != nil {
			return err
		}
		deletedEdges[edgeID] = struct{}{}
	}

	// 2. Delete all remaining incoming edges and their forward entries on source vertices.
	inIDs, err := p.scanAdjIDsLocked(inAdjPrefix(id))
	if err != nil {
		return err
	}
	for _, edgeID := range inIDs {
		if _, already := deletedEdges[edgeID]; already {
			continue
		}
		e, err := p.getEdgeLocked(edgeID)
		if err != nil {
			return err
		}
		if err := batch.Delete(edgeKey(edgeID), nil); err != nil {
			return err
		}
		if err := batch.Delete(inAdjKey(id, edgeID), nil); err != nil {
			return err
		}
		if err := batch.Delete(outAdjKey(e.SourceID, edgeID), nil); err != nil {
			return err
		}
	}

	// 3. Delete the vertex and bump graph version in the same atomic batch.
	nextVer := p.version + 1
	if err := batch.Delete(vertexKey(id), nil); err != nil {
		return err
	}
	if err := setBatchVersion(batch, nextVer); err != nil {
		return err
	}
	if err := batch.Commit(p.writeOpts); err != nil {
		return err
	}

	p.version = nextVer
	return nil
}

func (p *PebbleStore) CreateEdge(ctx context.Context, e model.Edge) (model.Edge, error) {
	if err := ctx.Err(); err != nil {
		return model.Edge{}, err
	}
	if !isValidID(e.ID) || !isValidID(e.SourceID) || !isValidID(e.TargetID) || e.Relation == "" {
		return model.Edge{}, model.ErrInvalidInput
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if exists, err := p.keyExists(edgeKey(e.ID)); err != nil {
		return model.Edge{}, err
	} else if exists {
		return model.Edge{}, model.ErrEdgeExists
	}

	if exists, err := p.keyExists(vertexKey(e.SourceID)); err != nil {
		return model.Edge{}, err
	} else if !exists {
		return model.Edge{}, model.ErrVertexNotFound
	}

	if exists, err := p.keyExists(vertexKey(e.TargetID)); err != nil {
		return model.Edge{}, err
	} else if !exists {
		return model.Edge{}, model.ErrVertexNotFound
	}

	nextVer := p.version + 1
	stored := model.Edge{
		ID:         e.ID,
		SourceID:   e.SourceID,
		TargetID:   e.TargetID,
		Relation:   e.Relation,
		Properties: maps.Clone(e.Properties),
		Version:    nextVer,
	}

	raw, err := json.Marshal(stored)
	if err != nil {
		return model.Edge{}, fmt.Errorf("marshal edge: %w", err)
	}

	batch := p.db.NewBatch()
	defer batch.Close()

	if err := batch.Set(edgeKey(e.ID), raw, nil); err != nil {
		return model.Edge{}, err
	}
	if err := batch.Set(outAdjKey(e.SourceID, e.ID), nil, nil); err != nil {
		return model.Edge{}, err
	}
	if err := batch.Set(inAdjKey(e.TargetID, e.ID), nil, nil); err != nil {
		return model.Edge{}, err
	}
	if err := setBatchVersion(batch, nextVer); err != nil {
		return model.Edge{}, err
	}
	if err := batch.Commit(p.writeOpts); err != nil {
		return model.Edge{}, err
	}

	p.version = nextVer
	return cloneEdge(stored), nil
}

func (p *PebbleStore) GetEdge(ctx context.Context, id string) (model.Edge, error) {
	if err := ctx.Err(); err != nil {
		return model.Edge{}, err
	}
	if !isValidID(id) {
		return model.Edge{}, model.ErrInvalidInput
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.getEdgeLocked(id)
}

func (p *PebbleStore) getEdgeLocked(id string) (model.Edge, error) {
	val, closer, err := p.db.Get(edgeKey(id))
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

func (p *PebbleStore) DeleteEdge(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !isValidID(id) {
		return model.ErrInvalidInput
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	e, err := p.getEdgeLocked(id)
	if err != nil {
		return err
	}

	nextVer := p.version + 1
	batch := p.db.NewBatch()
	defer batch.Close()

	if err := batch.Delete(edgeKey(id), nil); err != nil {
		return err
	}
	if err := batch.Delete(outAdjKey(e.SourceID, id), nil); err != nil {
		return err
	}
	if err := batch.Delete(inAdjKey(e.TargetID, id), nil); err != nil {
		return err
	}
	if err := setBatchVersion(batch, nextVer); err != nil {
		return err
	}
	if err := batch.Commit(p.writeOpts); err != nil {
		return err
	}

	p.version = nextVer
	return nil
}

func (p *PebbleStore) GetNeighbors(ctx context.Context, vertexID string, dir model.Direction, relation string) ([]model.Edge, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !isValidID(vertexID) {
		return nil, model.ErrInvalidInput
	}
	if dir != model.DirectionOut && dir != model.DirectionIn && dir != model.DirectionBoth {
		return nil, model.ErrInvalidInput
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	exists, err := p.keyExists(vertexKey(vertexID))
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, model.ErrVertexNotFound
	}

	var edgeIDs []string
	if dir == model.DirectionOut || dir == model.DirectionBoth {
		outIDs, err := p.scanAdjIDsLocked(outAdjPrefix(vertexID))
		if err != nil {
			return nil, err
		}
		edgeIDs = append(edgeIDs, outIDs...)
	}
	if dir == model.DirectionIn || dir == model.DirectionBoth {
		inIDs, err := p.scanAdjIDsLocked(inAdjPrefix(vertexID))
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
		e, err := p.getEdgeLocked(edgeID)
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

func (p *PebbleStore) GraphVersion(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.version, nil
}

func (p *PebbleStore) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.db == nil {
		return nil
	}
	err := p.db.Close()
	p.db = nil
	return err
}

// --- Internal helpers ---

func (p *PebbleStore) keyExists(key []byte) (bool, error) {
	_, closer, err := p.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_ = closer.Close()
	return true, nil
}

func (p *PebbleStore) scanAdjIDsLocked(prefix []byte) ([]string, error) {
	iter, err := p.db.NewIter(&pebble.IterOptions{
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

func setBatchVersion(batch *pebble.Batch, ver int64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(ver))
	return batch.Set(metaVersionKey(), buf[:], nil)
}
