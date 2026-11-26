package pgstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// storedEpoch is a controller_epochs row.
type storedEpoch struct {
	epoch          storagev1.ControllerEpoch
	previousEpoch  *int64
	previousHolder *string
	advancedAt     *time.Time
}

// errNoEpoch reports that the dataset holds no epoch under a name.
var errNoEpoch = errors.New("no controller epoch")

func readEpoch(ctx context.Context, tx pgx.Tx, name string) (storedEpoch, error) {
	var (
		stored                storedEpoch
		acquiredAt, updatedAt string
		advancedAt            *string
	)
	err := tx.QueryRow(ctx, `SELECT name, epoch, holder_id, request_digest, version, acquired_at, updated_at,
		previous_epoch, previous_holder_id, advanced_at FROM controller_epochs WHERE name = $1`, name).Scan(
		&stored.epoch.Name, &stored.epoch.Epoch, &stored.epoch.HolderID, &stored.epoch.RequestDigest,
		&stored.epoch.Version, &acquiredAt, &updatedAt, &stored.previousEpoch, &stored.previousHolder, &advancedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return storedEpoch{}, errNoEpoch
	}
	if err != nil {
		return storedEpoch{}, fmt.Errorf("read controller epoch: %w", err)
	}
	if stored.epoch.AcquiredAt, err = decodeTime(acquiredAt); err != nil {
		return storedEpoch{}, err
	}
	if stored.epoch.UpdatedAt, err = decodeTime(updatedAt); err != nil {
		return storedEpoch{}, err
	}
	if stored.advancedAt, err = decodeOptionalTime(advancedAt); err != nil {
		return storedEpoch{}, err
	}
	return stored, nil
}

// AdvanceControllerEpoch implements storagev1.ControllerEpochAdvancer. It
// locks the dataset row for update, so it waits for writes in progress, which
// hold it for share, and a write that reads the row after the advance sees
// the new epoch.
func (s *Store) AdvanceControllerEpoch(
	ctx context.Context, request storagev1.AdvanceControllerEpochRequest,
) (storagev1.ControllerEpochMirrorState, error) {
	if err := request.Validate(); err != nil {
		return storagev1.ControllerEpochMirrorState{}, err
	}
	name, err := storagev1.NormalizeControllerEpochName(request.Epoch.Name)
	if err != nil {
		return storagev1.ControllerEpochMirrorState{}, err
	}
	epoch := request.Epoch
	epoch.Name = name
	var state storagev1.ControllerEpochMirrorState
	err = s.inTx(ctx, s.control, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		record, err := lockDatasetForUpdate(ctx, tx)
		if err != nil {
			return err
		}
		if err := record.requireCompatible(); err != nil {
			return err
		}
		if err := record.requireDataset(request.DatasetID); err != nil {
			return err
		}
		binding := record.binding
		if binding.installation != "" && binding.installation != request.InstallationID {
			return storagev1.FencedErrorf("dataset belongs to installation %q, not %q", binding.installation, request.InstallationID)
		}
		if err := binding.refuseDetached(); err != nil {
			return err
		}
		current, err := readEpoch(ctx, tx, name)
		if err != nil && !errors.Is(err, errNoEpoch) {
			return err
		}
		if request.AcknowledgedEpoch > 0 && current.epoch.Epoch < request.AcknowledgedEpoch {
			return fmt.Errorf("%w: dataset controller epoch %q is at %d, below acknowledged epoch %d",
				storagev1.ErrNotReady, name, current.epoch.Epoch, request.AcknowledgedEpoch)
		}
		if err := storeAdvancedEpoch(ctx, tx, epoch, current, err == nil, record.now); err != nil {
			return err
		}
		if binding.installation == "" {
			// The dataset now belongs to this installation, which has not
			// bound it itself: no record and switch generation 0.
			boundAt, err := encodeTime(record.now)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE dataset SET installation_id = $1, bound_at = $2`,
				request.InstallationID, boundAt); err != nil {
				return fmt.Errorf("bind dataset installation: %w", err)
			}
		}
		if err := bumpGuard(ctx, tx); err != nil {
			return err
		}
		state, err = mirrorState(ctx, tx, name)
		return err
	})
	if err != nil {
		return storagev1.ControllerEpochMirrorState{}, err
	}
	return state, nil
}

// storeAdvancedEpoch stores epoch under the forward-only rules: a first epoch
// is stored, a lower one is fenced, an identical one changes nothing, any
// other record at the same epoch conflicts, and a higher one replaces the
// stored epoch and records it as previous.
func storeAdvancedEpoch(
	ctx context.Context, tx pgx.Tx, epoch storagev1.ControllerEpoch, current storedEpoch, exists bool, now time.Time,
) error {
	acquiredAt, err := encodeTime(epoch.AcquiredAt)
	if err != nil {
		return err
	}
	updatedAt, err := encodeTime(epoch.UpdatedAt)
	if err != nil {
		return err
	}
	advancedAt, err := encodeTime(now)
	if err != nil {
		return err
	}
	switch {
	case !exists:
		_, err := tx.Exec(ctx, `INSERT INTO controller_epochs (name, epoch, holder_id, request_digest, version,
			acquired_at, updated_at, advanced_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			epoch.Name, epoch.Epoch, epoch.HolderID, epoch.RequestDigest, epoch.Version, acquiredAt, updatedAt, advancedAt)
		if err != nil {
			return fmt.Errorf("store controller epoch: %w", err)
		}
		return nil
	case epoch.Epoch < current.epoch.Epoch:
		return storagev1.FencedErrorf("controller epoch %q is at %d, the advance is to %d", epoch.Name, current.epoch.Epoch, epoch.Epoch)
	case epoch.Epoch == current.epoch.Epoch:
		if epoch.HolderID != current.epoch.HolderID || epoch.RequestDigest != current.epoch.RequestDigest {
			return storagev1.ConflictErrorf("controller epoch %q already holds epoch %d with a different holder or digest",
				epoch.Name, epoch.Epoch)
		}
		return nil
	}
	_, err = tx.Exec(ctx, `UPDATE controller_epochs SET epoch = $1, holder_id = $2, request_digest = $3, version = $4,
		acquired_at = $5, updated_at = $6, previous_epoch = $7, previous_holder_id = $8, advanced_at = $9 WHERE name = $10`,
		epoch.Epoch, epoch.HolderID, epoch.RequestDigest, epoch.Version, acquiredAt, updatedAt,
		current.epoch.Epoch, current.epoch.HolderID, advancedAt, epoch.Name)
	if err != nil {
		return fmt.Errorf("advance controller epoch: %w", err)
	}
	return nil
}

// GetControllerEpochMirror implements storagev1.ControllerEpochAdvancer.
func (s *Store) GetControllerEpochMirror(ctx context.Context, name string) (storagev1.ControllerEpochMirrorState, error) {
	name, err := storagev1.NormalizeControllerEpochName(name)
	if err != nil {
		return storagev1.ControllerEpochMirrorState{}, err
	}
	var state storagev1.ControllerEpochMirrorState
	err = s.inTx(ctx, s.control, readOnly, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		state, err = mirrorState(ctx, tx, name)
		return err
	})
	if err != nil {
		return storagev1.ControllerEpochMirrorState{}, err
	}
	return state, nil
}

// mirrorState reads the epoch the dataset holds under name, with the dataset
// and installation it belongs to.
func mirrorState(ctx context.Context, tx pgx.Tx, name string) (storagev1.ControllerEpochMirrorState, error) {
	record, err := readDataset(ctx, tx)
	if err != nil {
		return storagev1.ControllerEpochMirrorState{}, err
	}
	if err := record.requireCompatible(); err != nil {
		return storagev1.ControllerEpochMirrorState{}, err
	}
	stored, err := readEpoch(ctx, tx, name)
	if errors.Is(err, errNoEpoch) {
		return storagev1.ControllerEpochMirrorState{}, fmt.Errorf("%w: controller epoch %q", storagev1.ErrNotFound, name)
	}
	if err != nil {
		return storagev1.ControllerEpochMirrorState{}, err
	}
	state := storagev1.ControllerEpochMirrorState{
		DatasetID:      record.id,
		Epoch:          stored.epoch,
		InstallationID: record.binding.installation,
	}
	if stored.previousEpoch != nil {
		previous := storagev1.ControllerEpochFence{Name: name, Epoch: *stored.previousEpoch}
		if stored.previousHolder != nil {
			previous.HolderID = *stored.previousHolder
		}
		state.Previous = &previous
	}
	if stored.advancedAt != nil {
		state.AdvancedAt = *stored.advancedAt
	}
	return state, nil
}

// SyncControllerEpochMirror implements storagev1.ControllerEpochMirror: it
// records the exact epoch Kubernetes granted, moving a stale mirror forward
// but never rewinding it or replacing conflicting evidence at the same
// epoch. A dataset that belongs to an installation moves its epoch only
// through AdvanceControllerEpoch.
func (s *Store) SyncControllerEpochMirror(ctx context.Context, authoritative storagev1.ControllerEpoch) error {
	name, err := storagev1.NormalizeControllerEpochName(authoritative.Name)
	if err != nil {
		return err
	}
	authoritative.Name = name
	authoritative.HolderID = strings.TrimSpace(authoritative.HolderID)
	if err := storagev1.ValidateControlIdentifier("controller epoch holder ID", authoritative.HolderID); err != nil {
		return err
	}
	if err := storagev1.ValidateCanonicalDigest("controller epoch request digest", authoritative.RequestDigest); err != nil {
		return err
	}
	if authoritative.Epoch < 1 || authoritative.Version < 1 {
		return storagev1.ValidationErrorf("mirrored controller epoch and version must be positive")
	}
	return s.inTx(ctx, s.control, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		record, err := lockDatasetForUpdate(ctx, tx)
		if err != nil {
			return err
		}
		if err := record.requireCompatible(); err != nil {
			return err
		}
		if record.binding.installation != "" {
			return storagev1.FencedErrorf("dataset belongs to installation %q; its controller epoch moves only through AdvanceControllerEpoch",
				record.binding.installation)
		}
		epoch := authoritative
		if epoch.AcquiredAt.IsZero() {
			epoch.AcquiredAt = record.now
		}
		if epoch.UpdatedAt.IsZero() {
			epoch.UpdatedAt = record.now
		}
		current, err := readEpoch(ctx, tx, name)
		exists := err == nil
		if err != nil && !errors.Is(err, errNoEpoch) {
			return err
		}
		if exists {
			if current.epoch.Epoch > epoch.Epoch {
				return storagev1.ConflictErrorf("controller epoch mirror %q is ahead at %d, authoritative epoch is %d",
					name, current.epoch.Epoch, epoch.Epoch)
			}
			if current.epoch.Epoch == epoch.Epoch {
				if current.epoch.HolderID != epoch.HolderID || current.epoch.RequestDigest != epoch.RequestDigest {
					return storagev1.ConflictErrorf("controller epoch mirror %q conflicts at epoch %d", name, epoch.Epoch)
				}
				return nil
			}
		}
		acquiredAt, err := encodeTime(epoch.AcquiredAt)
		if err != nil {
			return err
		}
		updatedAt, err := encodeTime(epoch.UpdatedAt)
		if err != nil {
			return err
		}
		if exists {
			_, err = tx.Exec(ctx, `UPDATE controller_epochs SET epoch = $1, holder_id = $2, request_digest = $3,
				version = $4, acquired_at = $5, updated_at = $6 WHERE name = $7`,
				epoch.Epoch, epoch.HolderID, epoch.RequestDigest, epoch.Version, acquiredAt, updatedAt, name)
		} else {
			_, err = tx.Exec(ctx, `INSERT INTO controller_epochs (name, epoch, holder_id, request_digest, version,
				acquired_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
				name, epoch.Epoch, epoch.HolderID, epoch.RequestDigest, epoch.Version, acquiredAt, updatedAt)
		}
		if err != nil {
			return fmt.Errorf("store controller epoch mirror: %w", err)
		}
		return bumpGuard(ctx, tx)
	})
}
