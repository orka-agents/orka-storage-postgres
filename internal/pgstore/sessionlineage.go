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

// ProjectSessionLineage implements storagev1.SessionLineageStore: it stores
// the lineage Kubernetes established, or returns the stored one when it is
// the same. A stored lineage that differs, or another Session's lineage
// with the same Session UID, is ErrConflict.
func (s *Store) ProjectSessionLineage(ctx context.Context, lineage storagev1.SessionLineage) (*storagev1.SessionLineage, error) {
	return writeOperation(ctx, s, "ProjectSessionLineage", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (*storagev1.SessionLineage, error) {
			if err := lineage.Validate(); err != nil {
				return nil, err
			}
			existing, err := readSessionLineage(ctx, tx, lineage.Namespace, lineage.SessionName)
			if err == nil {
				if mismatch := sessionLineageMismatch(existing, lineage); mismatch != "" {
					return nil, storagev1.ConflictErrorf("session %s/%s lineage %s", lineage.Namespace, lineage.SessionName, mismatch)
				}
				return existing, nil
			}
			if !errors.Is(err, storagev1.ErrNotFound) {
				return nil, err
			}
			var taken bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_lineages WHERE session_uid = $1)`,
				lineage.SessionUID).Scan(&taken); err != nil {
				return nil, fmt.Errorf("read the lineage of session UID %q: %w", lineage.SessionUID, err)
			}
			if taken {
				return nil, storagev1.ConflictErrorf("session UID %q has the lineage of another Session", lineage.SessionUID)
			}
			result := lineage
			result.CreatedAt, result.UpdatedAt = lineage.CreatedAt.UTC(), lineage.UpdatedAt.UTC()
			createdAt, err := encodeTime(result.CreatedAt)
			if err != nil {
				return nil, err
			}
			updatedAt, err := encodeTime(result.UpdatedAt)
			if err != nil {
				return nil, err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO session_lineages (namespace, session_name, namespace_uid, session_uid,
					contract_version, lineage_generation, runtime_identity, config_digest, version, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
				result.Namespace, result.SessionName, result.NamespaceUID, result.SessionUID, result.ContractVersion,
				result.LineageGeneration, result.RuntimeIdentity, result.ConfigDigest, result.Version,
				createdAt, updatedAt); err != nil {
				return nil, fmt.Errorf("project session lineage: %w", err)
			}
			return &result, nil
		})
}

// GetSessionLineage implements storagev1.SessionLineageStore.
func (s *Store) GetSessionLineage(ctx context.Context, namespace, sessionName string) (*storagev1.SessionLineage, error) {
	if strings.TrimSpace(namespace) == "" || strings.TrimSpace(sessionName) == "" {
		return nil, storagev1.ValidationErrorf("session lineage namespace and session name are required")
	}
	var lineage *storagev1.SessionLineage
	err := s.read(ctx, "GetSessionLineage", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		lineage, err = readSessionLineage(ctx, tx, namespace, sessionName)
		return err
	})
	return lineage, err
}

func readSessionLineage(ctx context.Context, tx pgx.Tx, namespace, sessionName string) (*storagev1.SessionLineage, error) {
	var lineage storagev1.SessionLineage
	var createdAt, updatedAt string
	err := tx.QueryRow(ctx, `SELECT namespace, session_name, namespace_uid, session_uid, contract_version,
			lineage_generation, runtime_identity, config_digest, version, created_at, updated_at
		FROM session_lineages WHERE namespace = $1 AND session_name = $2`, namespace, sessionName).Scan(
		&lineage.Namespace, &lineage.SessionName, &lineage.NamespaceUID, &lineage.SessionUID, &lineage.ContractVersion,
		&lineage.LineageGeneration, &lineage.RuntimeIdentity, &lineage.ConfigDigest, &lineage.Version,
		&createdAt, &updatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read the lineage of session %s/%s: %w", namespace, sessionName, err)
	}
	if lineage.CreatedAt, err = decodeTime(createdAt); err != nil {
		return nil, err
	}
	if lineage.UpdatedAt, err = decodeTime(updatedAt); err != nil {
		return nil, err
	}
	return &lineage, nil
}

// sessionLineageMismatch describes how lineage differs from the stored one
// in a field the projection never changes, or returns "".
func sessionLineageMismatch(existing *storagev1.SessionLineage, lineage storagev1.SessionLineage) string {
	switch {
	case existing.ContractVersion != lineage.ContractVersion:
		return fmt.Sprintf("is bound to contract %s, not %s", existing.ContractVersion, lineage.ContractVersion)
	case existing.SessionUID != lineage.SessionUID:
		return "belongs to a different Session UID; a recreated same-name Session never attaches to old runtime state"
	case existing.NamespaceUID != lineage.NamespaceUID:
		return "belongs to a different namespace UID; a recreated same-name namespace never attaches to old runtime state"
	case existing.RuntimeIdentity != lineage.RuntimeIdentity:
		return fmt.Sprintf("is bound to runtime identity %q, not %q", existing.RuntimeIdentity, lineage.RuntimeIdentity)
	case existing.ConfigDigest != lineage.ConfigDigest:
		return fmt.Sprintf("is bound to configuration digest %q, not %q", existing.ConfigDigest, lineage.ConfigDigest)
	case existing.LineageGeneration != lineage.LineageGeneration:
		return fmt.Sprintf("has lineage generation %d, not %d", existing.LineageGeneration, lineage.LineageGeneration)
	default:
		return ""
	}
}
