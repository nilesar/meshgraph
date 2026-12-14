package snapshot

import (
	"context"
	"errors"
	"fmt"

	"meshgraph/internal/graph/model"
	"meshgraph/internal/graph/storage"
	"meshgraph/internal/graph/wal"
)

var errTargetVersionReached = errors.New("target version reached")

// ReconstructAt rebuilds the exact historical graph state at targetVersion
// by replaying WAL records with Version <= targetVersion into a MemoryStore.
func ReconstructAt(ctx context.Context, walPath string, targetVersion int64) (*storage.MemoryStore, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if targetVersion < 0 {
		return nil, fmt.Errorf("%w: targetVersion must be >= 0", model.ErrInvalidInput)
	}

	mem := storage.NewMemoryStore()
	if targetVersion == 0 {
		return mem, nil
	}

	err := wal.Replay(walPath, func(rec wal.Record) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if rec.Version > targetVersion {
			return errTargetVersionReached
		}
		if err := wal.Apply(ctx, mem, rec); err != nil {
			return fmt.Errorf("apply wal version %d (op %d): %w", rec.Version, rec.Op, err)
		}
		return nil
	})
	if err != nil && !errors.Is(err, errTargetVersionReached) {
		_ = mem.Close()
		return nil, err
	}

	return mem, nil
}
