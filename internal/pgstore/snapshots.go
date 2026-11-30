package pgstore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// Execution snapshots arrive sealed by Orka. The adapter stores the nonce and
// ciphertext as opaque bytes and never decodes them.

// CreateSealedAgentExecutionSnapshot implements
// storagev1.SealedAgentExecutionSnapshotStore. An existing key is never
// replaced: it returns ErrConflict and changes nothing.
func (s *Store) CreateSealedAgentExecutionSnapshot(ctx context.Context, snapshot storagev1.SealedAgentExecutionSnapshot) error {
	_, err := writeOperation(ctx, s, "CreateSealedAgentExecutionSnapshot", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := snapshot.Validate(); err != nil {
				return noResult{}, err
			}
			createdAt, err := encodeTime(snapshot.CreatedAt.UTC())
			if err != nil {
				return noResult{}, err
			}
			inserted, err := tx.Exec(ctx, `INSERT INTO agent_execution_snapshots
					(task_uid, digest, schema_version, nonce, ciphertext, created_at)
				VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (task_uid, digest) DO NOTHING`,
				snapshot.Key.TaskUID, snapshot.Key.Digest, snapshot.SchemaVersion, snapshot.Nonce, snapshot.Ciphertext,
				createdAt)
			if err != nil {
				return noResult{}, fmt.Errorf("persist agent execution snapshot: %w", err)
			}
			if inserted.RowsAffected() != 1 {
				return noResult{}, storagev1.ConflictErrorf("agent execution snapshot %s already exists", snapshot.Key.ID())
			}
			return noResult{}, nil
		})
	return err
}

// GetSealedAgentExecutionSnapshot implements
// storagev1.SealedAgentExecutionSnapshotStore.
func (s *Store) GetSealedAgentExecutionSnapshot(
	ctx context.Context, key storagev1.AgentExecutionSnapshotKey,
) (*storagev1.SealedAgentExecutionSnapshot, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}
	var snapshot *storagev1.SealedAgentExecutionSnapshot
	err := s.read(ctx, "GetSealedAgentExecutionSnapshot", func(ctx context.Context, tx pgx.Tx) error {
		read := storagev1.SealedAgentExecutionSnapshot{Key: key}
		var createdAt string
		err := tx.QueryRow(ctx, `SELECT schema_version, nonce, ciphertext, created_at
			FROM agent_execution_snapshots WHERE task_uid = $1 AND digest = $2`, key.TaskUID, key.Digest).
			Scan(&read.SchemaVersion, &read.Nonce, &read.Ciphertext, &createdAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read agent execution snapshot: %w", err)
		}
		if read.CreatedAt, err = decodeTime(createdAt); err != nil {
			return err
		}
		snapshot = &read
		return nil
	})
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

// ListSealedAgentExecutionSnapshots implements
// storagev1.SealedAgentExecutionSnapshotStore: by Task UID and digest, at
// most limit records a page. A full page probes for a following record by
// key only, so it never reads one more record's sealed bytes.
func (s *Store) ListSealedAgentExecutionSnapshots(
	ctx context.Context, cursor string, limit int,
) (*storagev1.SealedAgentExecutionSnapshotPage, error) {
	if err := validateSealedPageLimit(limit); err != nil {
		return nil, err
	}
	afterTaskUID, afterDigest, err := decodeKeysetCursor(cursor)
	if err != nil {
		return nil, err
	}
	var page *storagev1.SealedAgentExecutionSnapshotPage
	err = s.read(ctx, "ListSealedAgentExecutionSnapshots", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT task_uid, digest, schema_version, nonce, ciphertext, created_at
			FROM agent_execution_snapshots WHERE (task_uid, digest) > ($1, $2)
			ORDER BY task_uid, digest LIMIT $3`, afterTaskUID, afterDigest, limit)
		if err != nil {
			return fmt.Errorf("list sealed agent execution snapshots: %w", err)
		}
		read := &storagev1.SealedAgentExecutionSnapshotPage{Snapshots: make([]storagev1.SealedAgentExecutionSnapshot, 0)}
		var createdAt string
		var snapshot storagev1.SealedAgentExecutionSnapshot
		_, err = pgx.ForEachRow(rows, []any{&snapshot.Key.TaskUID, &snapshot.Key.Digest, &snapshot.SchemaVersion,
			&snapshot.Nonce, &snapshot.Ciphertext, &createdAt}, func() error {
			var err error
			if snapshot.CreatedAt, err = decodeTime(createdAt); err != nil {
				return err
			}
			read.Snapshots = append(read.Snapshots, snapshot)
			snapshot = storagev1.SealedAgentExecutionSnapshot{}
			return nil
		})
		if err != nil {
			return fmt.Errorf("list sealed agent execution snapshots: %w", err)
		}
		if len(read.Snapshots) == limit {
			last := read.Snapshots[limit-1].Key
			var more bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM agent_execution_snapshots
				WHERE (task_uid, digest) > ($1, $2))`, last.TaskUID, last.Digest).Scan(&more); err != nil {
				return fmt.Errorf("list sealed agent execution snapshots: %w", err)
			}
			if more {
				read.NextCursor = encodeKeysetCursor(last.TaskUID, last.Digest)
			}
		}
		page = read
		return nil
	})
	if err != nil {
		return nil, err
	}
	return page, nil
}

// validateSealedPageLimit enforces the contract's page bound on sealed
// record listings.
func validateSealedPageLimit(limit int) error {
	if limit < 1 || limit > storagev1.MaxSealedRecordPageSize {
		return storagev1.ValidationErrorf("page limit must be between 1 and %d", storagev1.MaxSealedRecordPageSize)
	}
	return nil
}

// encodeKeysetCursor and decodeKeysetCursor carry the last two-part key of a
// sealed record page, as the SQLite engine encodes it. The encoding is
// opaque to callers.
func encodeKeysetCursor(first, second string) string {
	encoded, _ := json.Marshal([2]string{first, second})
	return base64.RawURLEncoding.EncodeToString(encoded)
}

func decodeKeysetCursor(cursor string) (string, string, error) {
	if cursor == "" {
		return "", "", nil
	}
	encoded, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", "", storagev1.ValidationErrorf("invalid cursor")
	}
	var key [2]string
	if err := json.Unmarshal(encoded, &key); err != nil || key[0] == "" {
		return "", "", storagev1.ValidationErrorf("invalid cursor")
	}
	return key[0], key[1], nil
}

// ListAgentExecutionSnapshotMetadataBefore implements
// storagev1.AgentExecutionSnapshotLifecycleStore: snapshots created strictly
// before cutoff, by creation time, Task UID and digest.
func (s *Store) ListAgentExecutionSnapshotMetadataBefore(
	ctx context.Context, cutoff time.Time,
) ([]storagev1.AgentExecutionSnapshotMetadata, error) {
	if cutoff.IsZero() {
		return nil, storagev1.ValidationErrorf("snapshot metadata cutoff is required")
	}
	encodedCutoff, err := encodeTime(cutoff.UTC())
	if err != nil {
		return nil, err
	}
	var metadata []storagev1.AgentExecutionSnapshotMetadata
	err = s.read(ctx, "ListAgentExecutionSnapshotMetadataBefore", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT task_uid, digest, schema_version, created_at
			FROM agent_execution_snapshots WHERE created_at < $1
			ORDER BY created_at, task_uid, digest`, encodedCutoff)
		if err != nil {
			return fmt.Errorf("list agent execution snapshot metadata: %w", err)
		}
		read := make([]storagev1.AgentExecutionSnapshotMetadata, 0)
		var item storagev1.AgentExecutionSnapshotMetadata
		var createdAt string
		_, err = pgx.ForEachRow(rows, []any{&item.Key.TaskUID, &item.Key.Digest, &item.SchemaVersion, &createdAt},
			func() error {
				var err error
				if item.CreatedAt, err = decodeTime(createdAt); err != nil {
					return err
				}
				if err := item.Validate(); err != nil {
					return fmt.Errorf("validate stored agent execution snapshot metadata: %w", err)
				}
				read = append(read, item)
				return nil
			})
		if err != nil {
			return fmt.Errorf("list agent execution snapshot metadata: %w", err)
		}
		metadata = read
		return nil
	})
	if err != nil {
		return nil, err
	}
	return metadata, nil
}

// CountAgentExecutionSnapshotReferences implements
// storagev1.AgentExecutionSnapshotLifecycleStore, from one snapshot. A
// SessionTurn retains every snapshot of its Task UID. Prompt attempts are
// counted by the layer that stores them.
func (s *Store) CountAgentExecutionSnapshotReferences(
	ctx context.Context, key storagev1.AgentExecutionSnapshotKey,
) (storagev1.AgentExecutionSnapshotReferenceCounts, error) {
	if err := key.Validate(); err != nil {
		return storagev1.AgentExecutionSnapshotReferenceCounts{}, err
	}
	var counts storagev1.AgentExecutionSnapshotReferenceCounts
	err := s.read(ctx, "CountAgentExecutionSnapshotReferences", func(ctx context.Context, tx pgx.Tx) error {
		var read storagev1.AgentExecutionSnapshotReferenceCounts
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM session_turns WHERE task_uid = $1`, key.TaskUID).
			Scan(&read.SessionTurns); err != nil {
			return fmt.Errorf("count agent execution snapshot references: %w", err)
		}
		counts = read
		return nil
	})
	return counts, err
}

// DeleteAgentExecutionSnapshot implements
// storagev1.AgentExecutionSnapshotLifecycleStore. Deleting a missing key
// succeeds.
func (s *Store) DeleteAgentExecutionSnapshot(ctx context.Context, key storagev1.AgentExecutionSnapshotKey) error {
	_, err := writeOperation(ctx, s, "DeleteAgentExecutionSnapshot", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := key.Validate(); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM agent_execution_snapshots WHERE task_uid = $1 AND digest = $2`,
				key.TaskUID, key.Digest); err != nil {
				return noResult{}, fmt.Errorf("delete agent execution snapshot: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// DeleteAgentExecutionSnapshots implements
// storagev1.SealedAgentExecutionSnapshotStore.
func (s *Store) DeleteAgentExecutionSnapshots(ctx context.Context, taskUID string) error {
	_, err := writeOperation(ctx, s, "DeleteAgentExecutionSnapshots", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if strings.TrimSpace(taskUID) == "" {
				return noResult{}, storagev1.ValidationErrorf("snapshot task UID is required")
			}
			if _, err := tx.Exec(ctx, `DELETE FROM agent_execution_snapshots WHERE task_uid = $1`, taskUID); err != nil {
				return noResult{}, fmt.Errorf("delete agent execution snapshots: %w", err)
			}
			return noResult{}, nil
		})
	return err
}
