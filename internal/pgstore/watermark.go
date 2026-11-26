package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// AdvanceWriteWatermark implements storagev1.WriteWatermarkStore. The
// watermark lives in the dataset's schema, so a copy restored from an older
// backup holds the older value.
func (s *Store) AdvanceWriteWatermark(ctx context.Context) (storagev1.WriteWatermark, error) {
	return writeOperation(ctx, s, "AdvanceWriteWatermark", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (storagev1.WriteWatermark, error) {
			advancedAt, err := encodeTime(now)
			if err != nil {
				return storagev1.WriteWatermark{}, err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO write_watermark (value, advanced_at) VALUES (1, $1)
				ON CONFLICT (singleton) DO UPDATE SET value = write_watermark.value + 1, advanced_at = EXCLUDED.advanced_at`,
				advancedAt); err != nil {
				return storagev1.WriteWatermark{}, fmt.Errorf("advance the write watermark: %w", err)
			}
			return readWriteWatermark(ctx, tx)
		})
}

// GetWriteWatermark implements storagev1.WriteWatermarkStore.
func (s *Store) GetWriteWatermark(ctx context.Context) (storagev1.WriteWatermark, error) {
	var watermark storagev1.WriteWatermark
	err := s.inTx(ctx, s.control, readOnly, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		watermark, err = readWriteWatermark(ctx, tx)
		return err
	})
	if err != nil {
		return storagev1.WriteWatermark{}, err
	}
	return watermark, nil
}

func readWriteWatermark(ctx context.Context, tx pgx.Tx) (storagev1.WriteWatermark, error) {
	record, err := readDataset(ctx, tx)
	if err != nil {
		return storagev1.WriteWatermark{}, err
	}
	if err := record.requireCompatible(); err != nil {
		return storagev1.WriteWatermark{}, err
	}
	watermark := storagev1.WriteWatermark{DatasetID: record.id}
	var advancedAt string
	err = tx.QueryRow(ctx, `SELECT value, advanced_at FROM write_watermark`).Scan(&watermark.Value, &advancedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return watermark, nil
	}
	if err != nil {
		return storagev1.WriteWatermark{}, fmt.Errorf("read the write watermark: %w", err)
	}
	if watermark.AdvancedAt, err = decodeTime(advancedAt); err != nil {
		return storagev1.WriteWatermark{}, err
	}
	return watermark, nil
}
