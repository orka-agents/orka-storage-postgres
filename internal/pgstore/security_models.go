package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

func scanThreatModel(row rowScanner) (storagev1.ThreatModel, error) {
	var model storagev1.ThreatModel
	err := row.Scan(&model.Namespace, &model.RepositoryScan, &model.Version, &model.Content,
		&model.Source, &model.GeneratedByScan, timeColumn{&model.CreatedAt}, timeColumn{&model.UpdatedAt})
	return model, err
}

const threatModelColumns = `namespace,repository_scan,version,content,source,generated_by_scan,created_at,updated_at`

func (s *Store) GetLatestThreatModel(ctx context.Context, namespace, repositoryScan string) (*storagev1.ThreatModel, error) {
	var value storagev1.ThreatModel
	err := s.read(ctx, "GetLatestThreatModel", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		value, err = scanThreatModel(tx.QueryRow(ctx, `SELECT `+threatModelColumns+` FROM security_threat_models
			WHERE namespace=$1 AND repository_scan=$2 ORDER BY version DESC LIMIT 1`, namespace, repositoryScan))
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return &value, nil
}

func (s *Store) SaveThreatModel(ctx context.Context, model *storagev1.ThreatModel) error {
	return s.saveThreatModel(ctx, model, nil, "SaveThreatModel")
}

func (s *Store) SaveThreatModelIfVersion(ctx context.Context, model *storagev1.ThreatModel, expectedVersion int64) error {
	return s.saveThreatModel(ctx, model, &expectedVersion, "SaveThreatModelIfVersion")
}

func (s *Store) saveThreatModel(ctx context.Context, model *storagev1.ThreatModel, expected *int64, method string) error {
	if model == nil || model.Namespace == "" || model.RepositoryScan == "" {
		return storagev1.ValidationErrorf("%s requires a model, namespace, and RepositoryScan", method)
	}
	request := *model
	stored, err := writeOperation(
		ctx,
		s,
		method,
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (storagev1.ThreatModel, error) {
			var latest int64
			err := tx.QueryRow(ctx, `SELECT version FROM security_threat_models WHERE namespace=$1 AND repository_scan=$2 ORDER BY
    version DESC LIMIT 1`,
				request.Namespace, request.RepositoryScan).
				Scan(&latest)
			if errors.Is(err, pgx.ErrNoRows) {
				latest = 0
			} else if err != nil {
				return storagev1.ThreatModel{}, err
			}
			if expected != nil && *expected != latest {
				return storagev1.ThreatModel{}, fmt.Errorf(
					"%w: threat model version is %d, expected %d",
					storagev1.ErrConflict,
					latest,
					*expected,
				)
			}
			version := request.Version
			if version == 0 {
				version = latest + 1
			}
			created := request.CreatedAt
			if created.IsZero() {
				created = now
			}
			var times timeArgs
			createdText, updatedText := times.at(created), times.at(now)
			if times.err != nil {
				return storagev1.ThreatModel{}, times.err
			}
			if _, err := tx.Exec(
				ctx,
				`DELETE FROM security_threat_models WHERE namespace=$1 AND repository_scan=$2`,
				request.Namespace,
				request.RepositoryScan,
			); err != nil {
				return storagev1.ThreatModel{}, fmt.Errorf("replace threat model history: %w", err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO security_threat_models
			(namespace,repository_scan,version,content,source,generated_by_scan,created_at,updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, request.Namespace, request.RepositoryScan, version,
				request.Content, request.Source, request.GeneratedByScan, createdText, updatedText); err != nil {
				return storagev1.ThreatModel{}, fmt.Errorf("save threat model: %w", err)
			}
			return storagev1.ThreatModel{
				Namespace: request.Namespace, RepositoryScan: request.RepositoryScan, Version: version,
				Content: request.Content, Source: request.Source, GeneratedByScan: request.GeneratedByScan,
				CreatedAt: created.UTC(), UpdatedAt: now.UTC(),
			}, nil
		},
	)
	if err != nil {
		return err
	}
	*model = stored
	return nil
}
