package pgstore

import (
	"context"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// poolFor returns the pool of method's call class: the control pool for
// call-class control methods, the main pool for the rest.
func (s *Store) poolFor(method string) *pgxpool.Pool {
	if info, ok := storagev1.LookupMethod(method); ok && info.Class == storagev1.CallControl {
		return s.control
	}
	return s.main
}

// read runs fn as the read method in one read-only transaction, after
// checking that the adapter can serve the dataset.
func (s *Store) read(ctx context.Context, method string, fn func(context.Context, pgx.Tx) error) error {
	return s.inTx(ctx, s.poolFor(method), readOnly, func(ctx context.Context, tx pgx.Tx) error {
		record, err := readDataset(ctx, tx)
		if err != nil {
			return err
		}
		if err := record.requireCompatible(); err != nil {
			return err
		}
		return fn(ctx, tx)
	})
}

// writeStamp is the order stamp of a whole-object replacement, such as
// SaveResult and SaveArtifact: the (Fence.Epoch, Sequence) pair of its write
// envelope. A replacement applies only with a stamp greater than the stored
// one, so an older retry never overwrites a newer write, whichever commits
// last.
type writeStamp struct {
	epoch    int64
	sequence int64
}

// writeStampFrom returns the order stamp of the write ctx carries. Every
// write reaches its body with a validated envelope.
func writeStampFrom(ctx context.Context) (writeStamp, error) {
	envelope, ok := storagev1.WriteEnvelopeFrom(ctx)
	if !ok {
		return writeStamp{}, storagev1.ValidationErrorf("a whole-object replacement requires a write envelope")
	}
	if envelope.Sequence > math.MaxInt64 {
		return writeStamp{}, storagev1.ValidationErrorf("write envelope sequence %d exceeds %d",
			envelope.Sequence, int64(math.MaxInt64))
	}
	return writeStamp{epoch: envelope.Fence.Epoch, sequence: int64(envelope.Sequence)}, nil
}

// replaceCondition is the ON CONFLICT DO UPDATE condition that applies a
// replacement of a row of table only when the write's stamp is greater than
// the stored one.
func replaceCondition(table string) string {
	return fmt.Sprintf(" WHERE (%[1]s.write_epoch, %[1]s.write_seq) < (EXCLUDED.write_epoch, EXCLUDED.write_seq)", table)
}
