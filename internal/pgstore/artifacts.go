package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// Artifacts live in the same database as the state they belong to, so an
// artifact, its fence check and its operation receipt commit together. An
// artifact is addressed by namespace, Task name and filename; the owner's
// Task UID is reserved by the contract and not used to find one.

// SaveArtifact implements storagev1.ArtifactStore. It replaces a stored file
// only when the write's order stamp is greater than the stored file's; an
// older write succeeds without changing it.
func (s *Store) SaveArtifact(ctx context.Context, request storagev1.SaveArtifactRequest) error {
	_, err := writeOperation(ctx, s, "SaveArtifact", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			stamp, err := writeStampFrom(ctx)
			if err != nil {
				return noResult{}, err
			}
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return noResult{}, err
			}
			if len(request.Data) > storagev1.MaxArtifactBytes {
				return noResult{}, storagev1.TooLargeError{
					What:  fmt.Sprintf("artifact %q", request.Filename),
					Size:  int64(len(request.Data)),
					Limit: storagev1.MaxArtifactBytes,
				}
			}
			stored, err := encodeTime(now)
			if err != nil {
				return noResult{}, err
			}
			owner := request.Owner
			if _, err := tx.Exec(ctx, `INSERT INTO artifacts
				(namespace, task_name, filename, content_type, size, data, created_at, write_epoch, write_seq)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
				ON CONFLICT (namespace, task_name, filename) DO UPDATE SET
					content_type = EXCLUDED.content_type, size = EXCLUDED.size, data = EXCLUDED.data,
					created_at = EXCLUDED.created_at, write_epoch = EXCLUDED.write_epoch, write_seq = EXCLUDED.write_seq`+
				replaceCondition("artifacts"),
				owner.Namespace, owner.TaskName, request.Filename, request.ContentType, len(request.Data),
				nonNil(request.Data), stored, stamp.epoch, stamp.sequence); err != nil {
				return noResult{}, fmt.Errorf("save the artifact: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// GetArtifact implements storagev1.ArtifactStore.
func (s *Store) GetArtifact(ctx context.Context, key storagev1.ArtifactKey) ([]byte, string, error) {
	var (
		data        []byte
		contentType string
	)
	err := s.read(ctx, "GetArtifact", func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT data, content_type FROM artifacts
			WHERE namespace = $1 AND task_name = $2 AND filename = $3`,
			key.Owner.Namespace, key.Owner.TaskName, key.Filename).Scan(&data, &contentType)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read the artifact: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, "", err
	}
	return data, contentType, nil
}

// ListArtifacts implements storagev1.ArtifactStore: the metadata of a Task's
// artifacts, ordered by filename in byte order.
func (s *Store) ListArtifacts(ctx context.Context, owner storagev1.ArtifactOwner) ([]storagev1.ArtifactMetadata, error) {
	var artifacts []storagev1.ArtifactMetadata
	err := s.read(ctx, "ListArtifacts", func(ctx context.Context, tx pgx.Tx) error {
		artifacts = nil
		rows, err := tx.Query(ctx, `SELECT filename, content_type, size, created_at FROM artifacts
			WHERE namespace = $1 AND task_name = $2 ORDER BY filename`, owner.Namespace, owner.TaskName)
		if err != nil {
			return fmt.Errorf("list artifacts: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var (
				m         storagev1.ArtifactMetadata
				createdAt string
			)
			if err := rows.Scan(&m.Filename, &m.ContentType, &m.Size, &createdAt); err != nil {
				return fmt.Errorf("list artifacts: %w", err)
			}
			if m.CreatedAt, err = decodeTime(createdAt); err != nil {
				return err
			}
			artifacts = append(artifacts, m)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return artifacts, nil
}

// DeleteArtifacts implements storagev1.ArtifactStore: every artifact of a
// Task.
func (s *Store) DeleteArtifacts(ctx context.Context, owner storagev1.ArtifactOwner) error {
	_, err := writeOperation(ctx, s, "DeleteArtifacts", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			return noResult{}, deleteTaskData(ctx, tx, owner.Namespace, owner.TaskName,
				`DELETE FROM artifacts WHERE namespace = $1 AND task_name = $2`, owner.Namespace, owner.TaskName)
		})
	return err
}
