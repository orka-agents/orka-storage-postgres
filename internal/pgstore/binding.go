package pgstore

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// Binding states stored in dataset.binding_state. An empty state means
// BindDataset has not bound the dataset: it belongs to no installation, or to
// the one a controller epoch advance recorded in installation_id.
const (
	bindingStateNone     = ""
	bindingStateBound    = string(storagev1.DatasetBound)
	bindingStateDetached = string(storagev1.DatasetDetached)
)

// datasetBinding is the installation binding the dataset row holds.
type datasetBinding struct {
	installation   string
	recordUID      string
	generation     int64
	keyFingerprint string
	state          string
	boundAt        *time.Time
}

// validate refuses a row whose binding columns contradict one another.
func (b datasetBinding) validate() error {
	for field, value := range map[string]string{
		"installation ID": b.installation, "record UID": b.recordUID, "key fingerprint": b.keyFingerprint,
	} {
		if value != "" {
			if err := storagev1.ValidateControlIdentifier(field, value); err != nil {
				return err
			}
		}
	}
	switch b.state {
	case bindingStateNone:
		if b.recordUID != "" || b.generation != 0 || b.keyFingerprint != "" {
			return fmt.Errorf("a dataset that was never bound holds binding details")
		}
		if b.installation == "" && b.boundAt != nil {
			return fmt.Errorf("an unbound dataset holds a bind time")
		}
	case bindingStateBound, bindingStateDetached:
		if b.installation == "" || b.recordUID == "" || b.generation < 1 {
			return fmt.Errorf("a %s dataset lacks its installation, record or generation", b.state)
		}
	default:
		return fmt.Errorf("unknown binding state %q", b.state)
	}
	return nil
}

func (b datasetBinding) equal(other datasetBinding) bool {
	sameTime := (b.boundAt == nil) == (other.boundAt == nil) && (b.boundAt == nil || b.boundAt.Equal(*other.boundAt))
	return sameTime && b.installation == other.installation && b.recordUID == other.recordUID &&
		b.generation == other.generation && b.keyFingerprint == other.keyFingerprint && b.state == other.state
}

// public returns the binding as the contract reports it, or nil when the
// dataset belongs to no installation.
func (b datasetBinding) public() *storagev1.DatasetBinding {
	if b.installation == "" {
		return nil
	}
	binding := &storagev1.DatasetBinding{
		InstallationID:   b.installation,
		RecordUID:        b.recordUID,
		SwitchGeneration: b.generation,
		KeyFingerprint:   b.keyFingerprint,
		State:            storagev1.DatasetBound,
	}
	if b.state == bindingStateDetached {
		binding.State = storagev1.DatasetDetached
	}
	if b.boundAt != nil {
		binding.BoundAt = *b.boundAt
	}
	return binding
}

// unclaimedFor reports whether installation may bind the dataset as a new
// binding: it belongs to no installation, or only a controller epoch advance
// recorded installation.
func (b datasetBinding) unclaimedFor(installation string) bool {
	return b.installation == "" || (b.installation == installation && b.state == bindingStateNone)
}

// refuseDetached returns ErrDatasetDetached for a detached dataset.
func (b datasetBinding) refuseDetached() error {
	if b.state != bindingStateDetached {
		return nil
	}
	return fmt.Errorf("%w: installation %q left the dataset at switch generation %d",
		storagev1.ErrDatasetDetached, b.installation, b.generation)
}

// BindDataset implements storagev1.DatasetBindingStore.
func (s *Store) BindDataset(ctx context.Context, request storagev1.BindDatasetRequest) (storagev1.DatasetBinding, error) {
	if err := request.Validate(); err != nil {
		return storagev1.DatasetBinding{}, err
	}
	if request.Mode == storagev1.BindEmbedded {
		// Only an embedded provider accepts the mode; any other returns
		// ErrValidation, whatever the stored binding.
		return storagev1.DatasetBinding{}, storagev1.ValidationErrorf(
			"an embedded binding needs an embedded provider; this is a network adapter")
	}
	return s.changeDatasetBinding(ctx, request.DatasetID,
		func(ctx context.Context, tx pgx.Tx, record datasetRecord) (datasetBinding, error) {
			stored := record.binding
			if stored.state == bindingStateBound && stored.installation == request.InstallationID &&
				stored.recordUID == request.RecordUID && stored.generation == request.SwitchGeneration &&
				stored.keyFingerprint == request.KeyFingerprint {
				return stored, nil
			}
			if stored.installation != "" && stored.installation != request.InstallationID {
				return datasetBinding{}, bindingConflict(request.DatasetID, stored,
					"the dataset belongs to installation %q, not %q", stored.installation, request.InstallationID)
			}
			if err := checkBindMode(ctx, tx, request, record); err != nil {
				return datasetBinding{}, err
			}
			now := record.now
			return datasetBinding{
				installation:   request.InstallationID,
				recordUID:      request.RecordUID,
				generation:     request.SwitchGeneration,
				keyFingerprint: request.KeyFingerprint,
				state:          bindingStateBound,
				boundAt:        &now,
			}, nil
		})
}

// checkBindMode checks the mode's precondition against a dataset that belongs
// to the request's installation or to none.
func checkBindMode(ctx context.Context, tx pgx.Tx, request storagev1.BindDatasetRequest, record datasetRecord) error {
	stored := record.binding
	unclaimed := stored.unclaimedFor(request.InstallationID)
	higher := stored.generation < request.SwitchGeneration
	switch request.Mode {
	case storagev1.BindFresh:
		if !unclaimed {
			return bindingConflict(request.DatasetID, stored, "a fresh binding needs an unclaimed dataset")
		}
		if record.origin != storagev1.DatasetOriginNew {
			return bindingConflict(request.DatasetID, stored, "the dataset was %s, not created new", record.origin)
		}
		if record.complete {
			return bindingConflict(request.DatasetID, stored, "the dataset has completed its bootstrap")
		}
		populated, err := datasetHasRecords(ctx, tx)
		if err != nil {
			return err
		}
		if populated {
			return bindingConflict(request.DatasetID, stored, "the dataset holds records")
		}
	case storagev1.BindMigrated:
		if !unclaimed {
			return bindingConflict(request.DatasetID, stored, "a migrated binding needs an unclaimed dataset")
		}
		if record.origin != storagev1.DatasetOriginMigrated || record.state != storagev1.DatasetReady {
			return bindingConflict(request.DatasetID, stored, "the dataset is not a finished import from another provider")
		}
	case storagev1.BindAdopt:
		if !unclaimed && (stored.state != bindingStateDetached || !higher) {
			return bindingConflict(request.DatasetID, stored,
				"adopting needs an unclaimed dataset, or one detached from this installation at a lower generation")
		}
	case storagev1.BindRebind:
		if stored.installation == "" || !higher {
			return bindingConflict(request.DatasetID, stored,
				"rebinding needs a dataset of this installation at a lower generation")
		}
	default:
		return storagev1.ValidationErrorf("bind dataset mode %q is not defined", request.Mode)
	}
	return nil
}

// GetDatasetBinding implements storagev1.DatasetBindingStore.
func (s *Store) GetDatasetBinding(ctx context.Context, datasetID string) (storagev1.DatasetBinding, error) {
	if err := storagev1.ValidateControlIdentifier("dataset binding dataset ID", datasetID); err != nil {
		return storagev1.DatasetBinding{}, err
	}
	var binding *storagev1.DatasetBinding
	err := s.inTx(ctx, s.main, readOnly, func(ctx context.Context, tx pgx.Tx) error {
		record, err := readDataset(ctx, tx)
		if err != nil {
			return err
		}
		if err := record.requireCompatible(); err != nil {
			return err
		}
		if err := record.requireDataset(datasetID); err != nil {
			return err
		}
		binding = record.binding.public()
		return nil
	})
	if err != nil {
		return storagev1.DatasetBinding{}, err
	}
	if binding == nil {
		return storagev1.DatasetBinding{}, fmt.Errorf("%w: dataset %q is not bound", storagev1.ErrNotFound, datasetID)
	}
	return *binding, nil
}

// DetachDatasetBinding implements storagev1.DatasetBindingStore.
func (s *Store) DetachDatasetBinding(ctx context.Context, request storagev1.DetachDatasetRequest) (storagev1.DatasetBinding, error) {
	if err := request.Validate(); err != nil {
		return storagev1.DatasetBinding{}, err
	}
	return s.changeDatasetBinding(ctx, request.DatasetID,
		func(_ context.Context, _ pgx.Tx, record datasetRecord) (datasetBinding, error) {
			stored := record.binding
			if stored.installation != request.InstallationID {
				return datasetBinding{}, bindingConflict(request.DatasetID, stored,
					"the dataset does not belong to installation %q", request.InstallationID)
			}
			if stored.state == bindingStateDetached {
				if stored.recordUID == request.RecordUID && stored.generation == request.SwitchGeneration {
					return stored, nil
				}
				return datasetBinding{}, bindingConflict(request.DatasetID, stored,
					"the dataset was detached under another record or generation")
			}
			if stored.generation >= request.SwitchGeneration {
				return datasetBinding{}, bindingConflict(request.DatasetID, stored,
					"the dataset is bound at generation %d, not below %d", stored.generation, request.SwitchGeneration)
			}
			now := record.now
			detached := stored
			detached.recordUID = request.RecordUID
			detached.generation = request.SwitchGeneration
			detached.state = bindingStateDetached
			detached.boundAt = &now
			return detached, nil
		})
}

// UpdateBindingKeyFingerprint implements storagev1.DatasetBindingStore.
func (s *Store) UpdateBindingKeyFingerprint(
	ctx context.Context, request storagev1.UpdateBindingKeyRequest,
) (storagev1.DatasetBinding, error) {
	if err := request.Validate(); err != nil {
		return storagev1.DatasetBinding{}, err
	}
	return s.changeDatasetBinding(ctx, request.DatasetID,
		func(_ context.Context, _ pgx.Tx, record datasetRecord) (datasetBinding, error) {
			stored := record.binding
			if stored.state != bindingStateBound || stored.installation != request.InstallationID ||
				stored.recordUID != request.RecordUID || stored.generation != request.SwitchGeneration {
				return datasetBinding{}, bindingConflict(request.DatasetID, stored,
					"the dataset is not bound to installation %q under record %q at generation %d",
					request.InstallationID, request.RecordUID, request.SwitchGeneration)
			}
			switch stored.keyFingerprint {
			case request.KeyFingerprint:
				return stored, nil
			case request.PreviousKeyFingerprint:
				updated := stored
				updated.keyFingerprint = request.KeyFingerprint
				return updated, nil
			default:
				return datasetBinding{}, bindingConflict(request.DatasetID, stored,
					"the binding holds another key fingerprint than the one expected")
			}
		})
}

// CompleteDatasetBootstrap implements storagev1.DatasetBindingStore.
func (s *Store) CompleteDatasetBootstrap(ctx context.Context, datasetID string) error {
	if err := storagev1.ValidateControlIdentifier("complete dataset bootstrap dataset ID", datasetID); err != nil {
		return err
	}
	return s.inTx(ctx, s.control, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		record, err := lockDatasetForUpdate(ctx, tx)
		if err != nil {
			return err
		}
		if err := record.requireCompatible(); err != nil {
			return err
		}
		if err := record.requireDataset(datasetID); err != nil {
			return err
		}
		if record.complete {
			return nil
		}
		_, err = tx.Exec(ctx, `UPDATE dataset SET bootstrap_complete = true`)
		return err
	})
}

// changeDatasetBinding runs change against the stored binding in one
// transaction that locks the dataset row, and stores what it returns.
func (s *Store) changeDatasetBinding(
	ctx context.Context,
	datasetID string,
	change func(context.Context, pgx.Tx, datasetRecord) (datasetBinding, error),
) (storagev1.DatasetBinding, error) {
	var result datasetBinding
	err := s.inTx(ctx, s.control, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		record, err := lockDatasetForUpdate(ctx, tx)
		if err != nil {
			return err
		}
		if err := record.requireCompatible(); err != nil {
			return err
		}
		if err := record.requireDataset(datasetID); err != nil {
			return err
		}
		result, err = change(ctx, tx, record)
		if err != nil {
			return err
		}
		if result.equal(record.binding) {
			return nil
		}
		if err := result.validate(); err != nil {
			return fmt.Errorf("the binding change produced an invalid binding: %w", err)
		}
		boundAt, err := encodeOptionalTime(result.boundAt)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE dataset SET installation_id = $1, record_uid = $2, switch_generation = $3,
			key_fingerprint = $4, binding_state = $5, bound_at = $6, guard_generation = guard_generation + 1`,
			result.installation, result.recordUID, result.generation, result.keyFingerprint, result.state, boundAt)
		if err != nil {
			return fmt.Errorf("store the dataset binding: %w", err)
		}
		return nil
	})
	if err != nil {
		return storagev1.DatasetBinding{}, err
	}
	return *result.public(), nil
}

func bindingConflict(datasetID string, stored datasetBinding, format string, args ...any) error {
	return storagev1.BindingConflictError{
		DatasetID: datasetID,
		Binding:   stored.public(),
		Reason:    fmt.Sprintf(format, args...),
	}
}
