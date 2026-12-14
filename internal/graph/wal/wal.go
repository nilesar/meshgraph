package wal

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"

	"meshgraph/internal/graph/model"
)

const (
	frameHeaderSize = 8        // 4-byte body length + 4-byte IEEE CRC32
	bodyMetaSize    = 9        // 8-byte version + 1-byte OpType
	maxBodySize     = 16 << 20 // 16 MiB cap prevents OOM on corrupt length headers
)

var (
	ErrCorruptRecord = errors.New("corrupt WAL record")
	ErrUnknownOp     = errors.New("unknown WAL operation")
)

// OpType identifies a single graph mutation stored in the WAL.
type OpType uint8

const (
	OpCreateVertex OpType = 1
	OpUpdateVertex OpType = 2
	OpDeleteVertex OpType = 3
	OpCreateEdge   OpType = 4
	OpDeleteEdge   OpType = 5
)

// Record represents one versioned mutation in the graph WAL.
type Record struct {
	Version  int64         `json:"-"`
	Op       OpType        `json:"-"`
	Vertex   *model.Vertex `json:"vertex,omitempty"`
	Edge     *model.Edge   `json:"edge,omitempty"`
	TargetID string        `json:"target_id,omitempty"`
}

// Applier is the minimal write contract used to replay WAL records into any Store.
type Applier interface {
	CreateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error)
	UpdateVertex(ctx context.Context, v model.Vertex) (model.Vertex, error)
	DeleteVertex(ctx context.Context, id string) error
	CreateEdge(ctx context.Context, e model.Edge) (model.Edge, error)
	DeleteEdge(ctx context.Context, id string) error
}

// WAL is an append-only, CRC32-checksummed mutation log.
type WAL struct {
	mu         sync.Mutex
	path       string
	file       *os.File
	syncWrites bool
}

// Open opens or creates a WAL file at path for appending.
func Open(path string, syncWrites bool) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open wal %s: %w", path, err)
	}
	return &WAL{
		path:       path,
		file:       f,
		syncWrites: syncWrites,
	}, nil
}

// Path returns the filesystem path of the WAL file.
func (w *WAL) Path() string {
	return w.path
}

// Append encodes, checksums, and appends rec as one atomic framed record.
func (w *WAL) Append(rec Record) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal wal record: %w", err)
	}

	bodyLen := bodyMetaSize + len(payload)
	if bodyLen > maxBodySize {
		return fmt.Errorf("wal record exceeds max size (%d > %d)", bodyLen, maxBodySize)
	}

	frame := make([]byte, frameHeaderSize+bodyLen)
	body := frame[frameHeaderSize:]
	binary.BigEndian.PutUint64(body[0:8], uint64(rec.Version))
	body[8] = byte(rec.Op)
	copy(body[bodyMetaSize:], payload)

	binary.BigEndian.PutUint32(frame[0:4], uint32(bodyLen))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(body))

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return os.ErrClosed
	}
	if _, err := w.file.Write(frame); err != nil {
		return fmt.Errorf("write wal frame: %w", err)
	}
	if w.syncWrites {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("sync wal: %w", err)
		}
	}
	return nil
}

// Close flushes and closes the underlying WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

// Replay strictly reads every record from path and passes it to fn.
// Any truncated frame or CRC32 mismatch returns ErrCorruptRecord.
func Replay(path string, fn func(Record) error) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open wal for replay: %w", err)
	}
	defer f.Close()

	_, _, err = scanFrames(f, fn)
	return err
}

// Recover replays all valid records from path and, if a torn write or checksum
// corruption is found at the tail, truncates the file back to the last valid
// frame offset so future appends remain clean.
func Recover(path string, fn func(Record) error) (int64, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return 0, fmt.Errorf("open wal for recovery: %w", err)
	}
	defer f.Close()

	lastValidOffset, torn, err := scanFrames(f, fn)
	if err != nil && !torn {
		return lastValidOffset, err
	}
	if torn {
		if err := f.Truncate(lastValidOffset); err != nil {
			return lastValidOffset, fmt.Errorf("truncate torn wal tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			return lastValidOffset, fmt.Errorf("sync truncated wal: %w", err)
		}
	}
	return lastValidOffset, nil
}

// Apply replays a single WAL record against an Applier (e.g., MemoryStore).
func Apply(ctx context.Context, dst Applier, rec Record) error {
	switch rec.Op {
	case OpCreateVertex:
		if rec.Vertex == nil {
			return ErrCorruptRecord
		}
		_, err := dst.CreateVertex(ctx, *rec.Vertex)
		return err
	case OpUpdateVertex:
		if rec.Vertex == nil {
			return ErrCorruptRecord
		}
		_, err := dst.UpdateVertex(ctx, *rec.Vertex)
		return err
	case OpDeleteVertex:
		return dst.DeleteVertex(ctx, rec.TargetID)
	case OpCreateEdge:
		if rec.Edge == nil {
			return ErrCorruptRecord
		}
		_, err := dst.CreateEdge(ctx, *rec.Edge)
		return err
	case OpDeleteEdge:
		return dst.DeleteEdge(ctx, rec.TargetID)
	default:
		return fmt.Errorf("%w: %d", ErrUnknownOp, rec.Op)
	}
}

func scanFrames(r io.Reader, fn func(Record) error) (lastValidOffset int64, torn bool, err error) {
	var hdr [frameHeaderSize]byte

	for {
		_, readErr := io.ReadFull(r, hdr[:])
		if errors.Is(readErr, io.EOF) {
			return lastValidOffset, false, nil
		}
		if errors.Is(readErr, io.ErrUnexpectedEOF) {
			return lastValidOffset, true, ErrCorruptRecord
		}
		if readErr != nil {
			return lastValidOffset, false, readErr
		}

		bodyLen := binary.BigEndian.Uint32(hdr[0:4])
		wantCRC := binary.BigEndian.Uint32(hdr[4:8])
		if bodyLen < bodyMetaSize || bodyLen > maxBodySize {
			return lastValidOffset, true, ErrCorruptRecord
		}

		body := make([]byte, bodyLen)
		if _, readErr := io.ReadFull(r, body); readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				return lastValidOffset, true, ErrCorruptRecord
			}
			return lastValidOffset, false, readErr
		}

		if crc32.ChecksumIEEE(body) != wantCRC {
			return lastValidOffset, true, ErrCorruptRecord
		}

		var rec Record
		if err := json.Unmarshal(body[bodyMetaSize:], &rec); err != nil {
			return lastValidOffset, true, fmt.Errorf("%w: %v", ErrCorruptRecord, err)
		}
		rec.Version = int64(binary.BigEndian.Uint64(body[0:8]))
		rec.Op = OpType(body[8])

		if fn != nil {
			if err := fn(rec); err != nil {
				return lastValidOffset, false, err
			}
		}

		lastValidOffset += int64(frameHeaderSize) + int64(bodyLen)
	}
}
