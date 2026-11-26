package pgstore

import (
	"context"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// SetDatasetStateForTest moves the dataset to state as a migration does.
func SetDatasetStateForTest(ctx context.Context, s *Store, state storagev1.DatasetState) error {
	return s.inTx(ctx, s.control, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		return setDatasetState(ctx, tx, state)
	})
}
