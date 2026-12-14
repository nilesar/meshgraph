package storage

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/wal"
)

var _ Store = (*PebbleStore)(nil)

// PebbleStore is a durable, LSM-backed property graph storage engine
// paired with a versioned mutation WAL for replay and point-in-time recovery.
type PebbleStore struct {
	mu        sync.RWMutex
	db        *pebble.DB
	wal       *wal.WAL
	writeOpts *pebble.WriteOptions
	version   int64
}

// OpenPebbleStore opens or initializes a Pebble graph database and mutation WAL at dir.
func OpenPebbleStore(dir string, syncWrites bool) (*PebbleStore, error) {
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		return nil, fmt.Errorf("open pebble at %s: %w", dir, err)
	}

	mutWAL, err := wal.Open(filepath.Join(dir, "mutations.wal"), syncWrites)
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	wOpts := pebble.NoSync
	if syncWrites {
		wOpts = pebble.Sync
	}

	ps := &PebbleStore{
		db:        db,
		wal:       mutWAL,
		writeOpts: wOpts,
	}

	ver, err := ps.loadVersion()
	if err != nil {
		_ = mutWAL.Close()
		_ = db.Close()
		return nil, err
	}
	ps.version = ver
	return ps, nil
}

// WALPath returns the path to the mutation WAL file managed by this store.
func (p *PebbleStore) WALPath() string {
	return p.wal.Path()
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
	if err := validateVertex(v); err != nil {
		return model.Vertex{}, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	exists, err := keyExistsInKV(p.db, vertexKey(v.ID))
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
	if err := batchSetVertexIndexes(batch, stored); err != nil {
		return model.Vertex{}, err
	}
	if err := setBatchVersion(batch, nextVer); err != nil {
		return model.Vertex{}, err
	}

	if err := p.wal.Append(wal.Record{
		Version: nextVer,
		Op:      wal.OpCreateVertex,
		Vertex:  &stored,
	}); err != nil {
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

	return getVertexFromKV(p.db, id)
}

func (p *PebbleStore) UpdateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return model.Vertex{}, err
	}
	if err := validateVertex(v); err != nil {
		return model.Vertex{}, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	old, err := getVertexFromKV(p.db, v.ID)
	if err != nil {
		return model.Vertex{}, err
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

	if err := batchDeleteVertexIndexes(batch, old); err != nil {
		return model.Vertex{}, err
	}
	if err := batch.Set(vertexKey(v.ID), raw, nil); err != nil {
		return model.Vertex{}, err
	}
	if err := batchSetVertexIndexes(batch, stored); err != nil {
		return model.Vertex{}, err
	}
	if err := setBatchVersion(batch, nextVer); err != nil {
		return model.Vertex{}, err
	}

	if err := p.wal.Append(wal.Record{
		Version: nextVer,
		Op:      wal.OpUpdateVertex,
		Vertex:  &stored,
	}); err != nil {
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

	old, err := getVertexFromKV(p.db, id)
	if err != nil {
		return err
	}

	batch := p.db.NewBatch()
	defer batch.Close()

	deletedEdges := make(map[string]struct{})

	outIDs, err := scanTrailingIDsFromKV(p.db, outAdjPrefix(id))
	if err != nil {
		return err
	}
	for _, edgeID := range outIDs {
		e, err := getEdgeFromKV(p.db, edgeID)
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

	inIDs, err := scanTrailingIDsFromKV(p.db, inAdjPrefix(id))
	if err != nil {
		return err
	}
	for _, edgeID := range inIDs {
		if _, already := deletedEdges[edgeID]; already {
			continue
		}
		e, err := getEdgeFromKV(p.db, edgeID)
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

	nextVer := p.version + 1
	if err := batchDeleteVertexIndexes(batch, old); err != nil {
		return err
	}
	if err := batch.Delete(vertexKey(id), nil); err != nil {
		return err
	}
	if err := setBatchVersion(batch, nextVer); err != nil {
		return err
	}

	if err := p.wal.Append(wal.Record{
		Version:  nextVer,
		Op:       wal.OpDeleteVertex,
		TargetID: id,
	}); err != nil {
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

	if exists, err := keyExistsInKV(p.db, edgeKey(e.ID)); err != nil {
		return model.Edge{}, err
	} else if exists {
		return model.Edge{}, model.ErrEdgeExists
	}
	if exists, err := keyExistsInKV(p.db, vertexKey(e.SourceID)); err != nil {
		return model.Edge{}, err
	} else if !exists {
		return model.Edge{}, model.ErrVertexNotFound
	}
	if exists, err := keyExistsInKV(p.db, vertexKey(e.TargetID)); err != nil {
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

	if err := p.wal.Append(wal.Record{
		Version: nextVer,
		Op:      wal.OpCreateEdge,
		Edge:    &stored,
	}); err != nil {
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

	return getEdgeFromKV(p.db, id)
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

	e, err := getEdgeFromKV(p.db, id)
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

	if err := p.wal.Append(wal.Record{
		Version:  nextVer,
		Op:       wal.OpDeleteEdge,
		TargetID: id,
	}); err != nil {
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

	return getNeighborsFromKV(p.db, vertexID, dir, relation)
}

func (p *PebbleStore) FindByLabel(ctx context.Context, label string) ([]model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !isValidID(label) {
		return nil, model.ErrInvalidInput
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	return findVerticesByPrefixFromKV(p.db, labelPrefix(label))
}

func (p *PebbleStore) FindByProperty(ctx context.Context, key, value string) ([]model.Vertex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !isValidID(key) || strings.ContainsRune(value, '\x00') {
		return nil, model.ErrInvalidInput
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	return findVerticesByPrefixFromKV(p.db, propPrefix(key, value))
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
	var walErr, dbErr error
	if p.wal != nil {
		walErr = p.wal.Close()
		p.wal = nil
	}
	if p.db != nil {
		dbErr = p.db.Close()
		p.db = nil
	}
	return errors.Join(walErr, dbErr)
}

func batchSetVertexIndexes(batch *pebble.Batch, v model.Vertex) error {
	if v.Label != "" {
		if err := batch.Set(labelKey(v.Label, v.ID), nil, nil); err != nil {
			return err
		}
	}
	for k, val := range v.Properties {
		if err := batch.Set(propKey(k, val, v.ID), nil, nil); err != nil {
			return err
		}
	}
	return nil
}

func batchDeleteVertexIndexes(batch *pebble.Batch, v model.Vertex) error {
	if v.Label != "" {
		if err := batch.Delete(labelKey(v.Label, v.ID), nil); err != nil {
			return err
		}
	}
	for k, val := range v.Properties {
		if err := batch.Delete(propKey(k, val, v.ID), nil); err != nil {
			return err
		}
	}
	return nil
}

func setBatchVersion(batch *pebble.Batch, ver int64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(ver))
	return batch.Set(metaVersionKey(), buf[:], nil)
}
