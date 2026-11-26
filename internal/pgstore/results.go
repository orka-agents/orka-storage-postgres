package pgstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// SaveResult implements storagev1.ResultStore. It replaces a stored result
// only when the write's order stamp is greater than the stored result's; an
// older write succeeds without changing it.
func (s *Store) SaveResult(ctx context.Context, namespace, taskName string, data []byte) error {
	_, err := writeOperation(ctx, s, "SaveResult", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			if len(data) > storagev1.MaxResultBytes {
				return noResult{}, storagev1.TooLargeError{What: "result", Size: int64(len(data)), Limit: storagev1.MaxResultBytes}
			}
			stamp, err := writeStampFrom(ctx)
			if err != nil {
				return noResult{}, err
			}
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return noResult{}, err
			}
			stored, err := encodeTime(now)
			if err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO results
				(namespace, task_name, data, created_at, updated_at, write_epoch, write_seq)
				VALUES ($1, $2, $3, $4, $4, $5, $6)
				ON CONFLICT (namespace, task_name) DO UPDATE SET
					data = EXCLUDED.data, updated_at = EXCLUDED.updated_at,
					write_epoch = EXCLUDED.write_epoch, write_seq = EXCLUDED.write_seq`+replaceCondition("results"),
				namespace, taskName, nonNil(data), stored, stamp.epoch, stamp.sequence); err != nil {
				return noResult{}, fmt.Errorf("save the result: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// GetResult implements storagev1.ResultStore.
func (s *Store) GetResult(ctx context.Context, namespace, taskName string) ([]byte, error) {
	var data []byte
	err := s.read(ctx, "GetResult", func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT data FROM results WHERE namespace = $1 AND task_name = $2`,
			namespace, taskName).Scan(&data)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read the result: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

// DeleteResult implements storagev1.ResultStore. It removes the result with
// its stamp and the Task's prompt result receipts, and advances the Task's
// cleanup generation.
func (s *Store) DeleteResult(ctx context.Context, namespace, taskName string) error {
	_, err := writeOperation(ctx, s, "DeleteResult", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := advanceTaskDataCleanup(ctx, tx, namespace, taskName); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM prompt_result_receipts WHERE namespace = $1 AND task_name = $2`,
				namespace, taskName); err != nil {
				return noResult{}, fmt.Errorf("delete prompt result receipts: %w", err)
			}
			if _, err := tx.Exec(ctx, `DELETE FROM results WHERE namespace = $1 AND task_name = $2`,
				namespace, taskName); err != nil {
				return noResult{}, fmt.Errorf("delete the result: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// SavePromptResultReceipt implements storagev1.PromptResultReceiptStore. A
// receipt is immutable: saving it again with the same content succeeds, and
// with other content returns ErrDuplicateMismatch.
func (s *Store) SavePromptResultReceipt(ctx context.Context, receipt storagev1.PromptResultReceipt) error {
	receipt.AttemptID = strings.TrimSpace(receipt.AttemptID)
	receipt.Namespace = strings.TrimSpace(receipt.Namespace)
	receipt.TaskName = strings.TrimSpace(receipt.TaskName)
	receipt.OperationID = strings.TrimSpace(receipt.OperationID)
	_, err := writeOperation(ctx, s, "SavePromptResultReceipt", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := validatePromptResultReceipt(receipt); err != nil {
				return noResult{}, err
			}
			inserted, err := tx.Exec(ctx, `INSERT INTO prompt_result_receipts
				(attempt_id, namespace, task_name, operation_id, operation_digest, data)
				VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (attempt_id) DO NOTHING`,
				receipt.AttemptID, receipt.Namespace, receipt.TaskName, receipt.OperationID,
				receipt.OperationDigest, receipt.Data)
			if err != nil {
				return noResult{}, fmt.Errorf("save the prompt result receipt: %w", err)
			}
			if inserted.RowsAffected() == 1 {
				return noResult{}, nil
			}
			// The attempt ID already has a receipt: saving it again succeeds
			// only with the same content.
			stored, err := readPromptResultReceipt(ctx, tx, receipt.AttemptID)
			if err != nil {
				return noResult{}, err
			}
			if stored.Namespace != receipt.Namespace || stored.TaskName != receipt.TaskName ||
				stored.OperationID != receipt.OperationID || stored.OperationDigest != receipt.OperationDigest ||
				!bytes.Equal(stored.Data, receipt.Data) {
				return noResult{}, fmt.Errorf("%w: prompt result receipt %q was reused with different data",
					storagev1.ErrDuplicateMismatch, receipt.AttemptID)
			}
			return noResult{}, nil
		})
	return err
}

func validatePromptResultReceipt(receipt storagev1.PromptResultReceipt) error {
	if err := storagev1.ValidateControlIdentifier("prompt result receipt attempt ID", receipt.AttemptID); err != nil {
		return err
	}
	if receipt.Namespace == "" || receipt.TaskName == "" {
		return storagev1.ValidationErrorf("prompt result receipt namespace and task name are required")
	}
	if err := storagev1.ValidateControlIdentifier("prompt result receipt operation ID", receipt.OperationID); err != nil {
		return err
	}
	if err := storagev1.ValidateCanonicalDigest("prompt result receipt operation digest", receipt.OperationDigest); err != nil {
		return err
	}
	if receipt.Data == nil {
		return storagev1.ValidationErrorf("prompt result receipt data is required")
	}
	if len(receipt.Data) > storagev1.MaxResultBytes {
		return storagev1.TooLargeError{
			What: "prompt result receipt data", Size: int64(len(receipt.Data)), Limit: storagev1.MaxResultBytes,
		}
	}
	return nil
}

// GetPromptResultReceipt implements storagev1.PromptResultReceiptStore.
func (s *Store) GetPromptResultReceipt(ctx context.Context, attemptID string) (*storagev1.PromptResultReceipt, error) {
	attemptID = strings.TrimSpace(attemptID)
	if err := storagev1.ValidateControlIdentifier("prompt result receipt attempt ID", attemptID); err != nil {
		return nil, err
	}
	var receipt *storagev1.PromptResultReceipt
	err := s.read(ctx, "GetPromptResultReceipt", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		receipt, err = readPromptResultReceipt(ctx, tx, attemptID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return receipt, nil
}

func readPromptResultReceipt(ctx context.Context, tx pgx.Tx, attemptID string) (*storagev1.PromptResultReceipt, error) {
	receipt := &storagev1.PromptResultReceipt{AttemptID: attemptID}
	err := tx.QueryRow(ctx, `SELECT namespace, task_name, operation_id, operation_digest, data
		FROM prompt_result_receipts WHERE attempt_id = $1`, attemptID,
	).Scan(&receipt.Namespace, &receipt.TaskName, &receipt.OperationID, &receipt.OperationDigest, &receipt.Data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read the prompt result receipt: %w", err)
	}
	return receipt, nil
}

// nonNil returns data, or an empty slice for nil, since a stored value is
// never NULL.
func nonNil(data []byte) []byte {
	if data == nil {
		return []byte{}
	}
	return data
}
