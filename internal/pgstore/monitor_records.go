package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// The workflow records of a repository monitor: typed action and review
// results, review publications, maintainer commands, repair jobs, GitHub
// mutation audits and monitor events. Each is created once under its ID;
// those with an Update method are replaced in place.

const actionRecordColumns = `id, monitor_namespace, monitor_name, kind, number, action_kind, snapshot_digest, head_sha,
	task_name, command_event_id, work_action_id, monitor_generation, verdict, confidence, summary, payload_json,
	payload_digest, created_at`

func scanActionRecord(r rowScanner) (storagev1.ActionRecord, error) {
	var a storagev1.ActionRecord
	err := r.Scan(&a.ID, &a.MonitorNamespace, &a.MonitorName, &a.Kind, &a.Number, &a.ActionKind, &a.SnapshotDigest,
		&a.HeadSHA, &a.TaskName, &a.CommandEventID, &a.WorkActionID, &a.MonitorGeneration, &a.Verdict, &a.Confidence,
		&a.Summary, &a.PayloadJSON, &a.PayloadDigest, timeColumn{&a.CreatedAt})
	return a, err
}

func defaultPayload(a *storagev1.ActionRecord) {
	if a.PayloadJSON == "" {
		a.PayloadJSON = "{}"
	}
}

// fillCreatedAt gives a record without a creation time the write's time.
func fillCreatedAt(createdAt *time.Time, now time.Time) {
	if createdAt.IsZero() {
		*createdAt = now
	}
}

// CreateActionRecord implements storagev1.RepositoryMonitorStore.
func (s *Store) CreateActionRecord(ctx context.Context, record *storagev1.ActionRecord) error {
	return writeRecord(ctx, s, "CreateActionRecord", record,
		func(a *storagev1.ActionRecord) error {
			if a.ID == "" || a.MonitorNamespace == "" || a.MonitorName == "" || a.Kind == "" || a.ActionKind == "" {
				return storagev1.ValidationErrorf(
					"action record id, monitor namespace, monitor name, kind, and action kind are required")
			}
			defaultPayload(a)
			return nil
		},
		func(a *storagev1.ActionRecord, now time.Time) { fillCreatedAt(&a.CreatedAt, now) },
		func(ctx context.Context, tx pgx.Tx, a *storagev1.ActionRecord) error {
			createdAt, err := encodeTime(a.CreatedAt)
			if err != nil {
				return err
			}
			return insertRecord(ctx, tx, "action record "+a.ID, `INSERT INTO action_records (`+actionRecordColumns+`)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)`,
				a.ID, a.MonitorNamespace, a.MonitorName, a.Kind, a.Number, a.ActionKind, a.SnapshotDigest, a.HeadSHA,
				a.TaskName, a.CommandEventID, a.WorkActionID, a.MonitorGeneration, a.Verdict, a.Confidence, a.Summary,
				a.PayloadJSON, a.PayloadDigest, createdAt)
		})
}

// UpdateActionRecord implements storagev1.RepositoryMonitorStore: it replaces
// the result fields, so sensitive content can be redacted.
func (s *Store) UpdateActionRecord(ctx context.Context, record *storagev1.ActionRecord) error {
	return writeRecord(ctx, s, "UpdateActionRecord", record,
		func(a *storagev1.ActionRecord) error {
			if a.ID == "" || a.MonitorNamespace == "" {
				return storagev1.ValidationErrorf("action record id and monitor namespace are required")
			}
			defaultPayload(a)
			return nil
		},
		func(*storagev1.ActionRecord, time.Time) {},
		func(ctx context.Context, tx pgx.Tx, a *storagev1.ActionRecord) error {
			return updateRecord(ctx, tx, "action record "+a.ID, true, `UPDATE action_records
				SET verdict = $3, confidence = $4, summary = $5, payload_json = $6, payload_digest = $7
				WHERE monitor_namespace = $1 AND id = $2`,
				a.MonitorNamespace, a.ID, a.Verdict, a.Confidence, a.Summary, a.PayloadJSON, a.PayloadDigest)
		})
}

// GetActionRecord implements storagev1.RepositoryMonitorStore.
func (s *Store) GetActionRecord(ctx context.Context, namespace, id string) (*storagev1.ActionRecord, error) {
	return readMonitorRecord(ctx, s, "GetActionRecord", scanActionRecord,
		`SELECT `+actionRecordColumns+` FROM action_records WHERE monitor_namespace = $1 AND id = $2`, namespace, id)
}

// ListActionRecords implements storagev1.RepositoryMonitorStore: newest
// first, then by ID descending.
func (s *Store) ListActionRecords(ctx context.Context, filter storagev1.ActionRecordFilter) ([]storagev1.ActionRecord, string, error) {
	q := newMonitorQuery(`SELECT `+actionRecordColumns+` FROM action_records`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "kind", filter.Kind)
	monitorFilter(q, "number", filter.Number)
	monitorFilter(q, "action_kind", filter.ActionKind)
	monitorFilter(q, "task_name", filter.TaskName)
	return readMonitorPage(ctx, s, "ListActionRecords", q, "created_at DESC, id DESC", filter.Cursor, filter.Limit,
		scanActionRecord)
}

const reviewRecordColumns = `id, monitor_namespace, monitor_name, kind, number, head_sha, task_name, task_namespace,
	verdict, confidence, repairable, security_status, findings_json, summary, suggested_comment, validation_task,
	validation_image, validation_command_digest, validation_status, validation_evidence, rendered_comment, marker,
	github_review_id, github_comment_id, github_comment_url, created_at`

func scanReviewRecord(r rowScanner) (storagev1.ReviewRecord, error) {
	var v storagev1.ReviewRecord
	err := r.Scan(&v.ID, &v.MonitorNamespace, &v.MonitorName, &v.Kind, &v.Number, &v.HeadSHA, &v.TaskName,
		&v.TaskNamespace, &v.Verdict, &v.Confidence, &v.Repairable, &v.SecurityStatus, &v.FindingsJSON, &v.Summary,
		&v.SuggestedComment, &v.ValidationTask, &v.ValidationImage, &v.ValidationCommandDigest, &v.ValidationStatus,
		&v.ValidationEvidence, &v.RenderedComment, &v.Marker, &v.GitHubReviewID, &v.GitHubCommentID,
		&v.GitHubCommentURL, timeColumn{&v.CreatedAt})
	return v, err
}

// CreateReviewRecord implements storagev1.RepositoryMonitorStore.
func (s *Store) CreateReviewRecord(ctx context.Context, record *storagev1.ReviewRecord) error {
	return writeRecord(ctx, s, "CreateReviewRecord", record, noPreparation,
		func(v *storagev1.ReviewRecord, now time.Time) { fillCreatedAt(&v.CreatedAt, now) },
		func(ctx context.Context, tx pgx.Tx, v *storagev1.ReviewRecord) error {
			createdAt, err := encodeTime(v.CreatedAt)
			if err != nil {
				return err
			}
			return insertRecord(ctx, tx, "review record "+v.ID, `INSERT INTO review_records (`+reviewRecordColumns+`)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21,
					$22, $23, $24, $25, $26)`,
				v.ID, v.MonitorNamespace, v.MonitorName, v.Kind, v.Number, v.HeadSHA, v.TaskName, v.TaskNamespace,
				v.Verdict, v.Confidence, v.Repairable, v.SecurityStatus, v.FindingsJSON, v.Summary, v.SuggestedComment,
				v.ValidationTask, v.ValidationImage, v.ValidationCommandDigest, v.ValidationStatus, v.ValidationEvidence,
				v.RenderedComment, v.Marker, v.GitHubReviewID, v.GitHubCommentID, v.GitHubCommentURL, createdAt)
		})
}

// GetReviewRecord implements storagev1.RepositoryMonitorStore.
func (s *Store) GetReviewRecord(ctx context.Context, namespace, id string) (*storagev1.ReviewRecord, error) {
	return readMonitorRecord(ctx, s, "GetReviewRecord", scanReviewRecord,
		`SELECT `+reviewRecordColumns+` FROM review_records WHERE monitor_namespace = $1 AND id = $2`, namespace, id)
}

// ListReviewRecords implements storagev1.RepositoryMonitorStore: newest
// first, then by ID descending.
func (s *Store) ListReviewRecords(ctx context.Context, filter storagev1.ReviewRecordFilter) ([]storagev1.ReviewRecord, string, error) {
	q := newMonitorQuery(`SELECT `+reviewRecordColumns+` FROM review_records`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "kind", filter.Kind)
	monitorFilter(q, "number", filter.Number)
	monitorFilter(q, "head_sha", filter.HeadSHA)
	monitorFilter(q, "verdict", filter.Verdict)
	return readMonitorPage(ctx, s, "ListReviewRecords", q, "created_at DESC, id DESC", filter.Cursor, filter.Limit,
		scanReviewRecord)
}

const reviewPublishColumns = `id, monitor_namespace, monitor_name, item_kind, item_number, head_sha, run_id,
	review_task_name, review_record_id, phase, event, github_review_id, github_review_url, body_digest,
	inline_comment_count, skip_reason, error, created_at, updated_at`

func scanReviewPublish(r rowScanner) (storagev1.ReviewPublishRecord, error) {
	var p storagev1.ReviewPublishRecord
	err := r.Scan(&p.ID, &p.MonitorNamespace, &p.MonitorName, &p.ItemKind, &p.ItemNumber, &p.HeadSHA, &p.RunID,
		&p.ReviewTaskName, &p.ReviewRecordID, &p.Phase, &p.Event, &p.GitHubReviewID, &p.GitHubReviewURL, &p.BodyDigest,
		&p.InlineCommentCount, &p.SkipReason, &p.Error, timeColumn{&p.CreatedAt}, timeColumn{&p.UpdatedAt})
	return p, err
}

// CreateReviewPublishRecord implements storagev1.RepositoryMonitorStore. A
// head of an item has at most one publication started or succeeded; another
// is refused with ErrConflict.
func (s *Store) CreateReviewPublishRecord(ctx context.Context, record *storagev1.ReviewPublishRecord) error {
	return writeRecord(ctx, s, "CreateReviewPublishRecord", record,
		func(p *storagev1.ReviewPublishRecord) error {
			if p.ID == "" || p.MonitorNamespace == "" || p.MonitorName == "" {
				return storagev1.ValidationErrorf("review publish record id, namespace, and monitor name are required")
			}
			return nil
		},
		func(p *storagev1.ReviewPublishRecord, now time.Time) {
			fillCreatedAt(&p.CreatedAt, now)
			if p.UpdatedAt.IsZero() {
				p.UpdatedAt = p.CreatedAt
			}
		},
		func(ctx context.Context, tx pgx.Tx, p *storagev1.ReviewPublishRecord) error {
			var times timeArgs
			createdAt, updatedAt := times.at(p.CreatedAt), times.at(p.UpdatedAt)
			if times.err != nil {
				return times.err
			}
			return insertRecord(ctx, tx, "review publish record "+p.ID, `INSERT INTO review_publish_records (`+
				reviewPublishColumns+`) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
					$17, $18, $19)`,
				p.ID, p.MonitorNamespace, p.MonitorName, p.ItemKind, p.ItemNumber, p.HeadSHA, p.RunID, p.ReviewTaskName,
				p.ReviewRecordID, p.Phase, p.Event, p.GitHubReviewID, p.GitHubReviewURL, p.BodyDigest,
				p.InlineCommentCount, p.SkipReason, p.Error, createdAt, updatedAt)
		})
}

// UpdateReviewPublishRecord implements storagev1.RepositoryMonitorStore. A
// record without an update time gets the write's time.
func (s *Store) UpdateReviewPublishRecord(ctx context.Context, record *storagev1.ReviewPublishRecord) error {
	return writeRecord(ctx, s, "UpdateReviewPublishRecord", record,
		func(p *storagev1.ReviewPublishRecord) error {
			if p.ID == "" || p.MonitorNamespace == "" {
				return storagev1.ValidationErrorf("review publish record id and namespace are required")
			}
			return nil
		},
		func(p *storagev1.ReviewPublishRecord, now time.Time) {
			if p.UpdatedAt.IsZero() {
				p.UpdatedAt = now
			}
		},
		func(ctx context.Context, tx pgx.Tx, p *storagev1.ReviewPublishRecord) error {
			updatedAt, err := encodeTime(p.UpdatedAt)
			if err != nil {
				return err
			}
			return updateRecord(ctx, tx, "review publish record "+p.ID, true, `UPDATE review_publish_records
				SET phase = $3, event = $4, github_review_id = $5, github_review_url = $6, body_digest = $7,
					inline_comment_count = $8, skip_reason = $9, error = $10, updated_at = $11
				WHERE monitor_namespace = $1 AND id = $2`,
				p.MonitorNamespace, p.ID, p.Phase, p.Event, p.GitHubReviewID, p.GitHubReviewURL, p.BodyDigest,
				p.InlineCommentCount, p.SkipReason, p.Error, updatedAt)
		})
}

// GetReviewPublishRecord implements storagev1.RepositoryMonitorStore.
func (s *Store) GetReviewPublishRecord(ctx context.Context, namespace, id string) (*storagev1.ReviewPublishRecord, error) {
	return readMonitorRecord(ctx, s, "GetReviewPublishRecord", scanReviewPublish,
		`SELECT `+reviewPublishColumns+` FROM review_publish_records WHERE monitor_namespace = $1 AND id = $2`,
		namespace, id)
}

// ListReviewPublishRecords implements storagev1.RepositoryMonitorStore: most
// recently updated first, then by ID descending.
func (s *Store) ListReviewPublishRecords(
	ctx context.Context, filter storagev1.ReviewPublishRecordFilter,
) ([]storagev1.ReviewPublishRecord, string, error) {
	q := newMonitorQuery(`SELECT `+reviewPublishColumns+` FROM review_publish_records`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "item_kind", filter.ItemKind)
	monitorFilter(q, "item_number", filter.ItemNumber)
	monitorFilter(q, "head_sha", filter.HeadSHA)
	monitorFilter(q, "review_record_id", filter.ReviewRecordID)
	monitorFilter(q, "phase", filter.Phase)
	return readMonitorPage(ctx, s, "ListReviewPublishRecords", q, "updated_at DESC, id DESC", filter.Cursor,
		filter.Limit, scanReviewPublish)
}

const commandEventColumns = `id, monitor_namespace, monitor_name, repo, kind, number, source, delivery_id, label,
	monitor_generation, dedupe_key, idempotency_key, comment_id, comment_url, author, author_association, permission,
	command, intent, head_sha, issue_snapshot_digest, status, status_comment_id, created_repair_job_id, created_at,
	processed_at, error`

func scanCommandEvent(r rowScanner) (storagev1.CommandEvent, error) {
	var e storagev1.CommandEvent
	err := r.Scan(&e.ID, &e.MonitorNamespace, &e.MonitorName, &e.Repo, &e.Kind, &e.Number, &e.Source, &e.DeliveryID,
		&e.Label, &e.MonitorGeneration, &e.DedupeKey, &e.IdempotencyKey, &e.CommentID, &e.CommentURL, &e.Author,
		&e.AuthorAssociation, &e.Permission, &e.Command, &e.Intent, &e.HeadSHA, &e.IssueSnapshotDigest, &e.Status,
		&e.StatusCommentID, &e.CreatedRepairJobID, timeColumn{&e.CreatedAt}, optionalTimeColumn{&e.ProcessedAt},
		&e.Error)
	return e, err
}

// CreateCommandEvent implements storagev1.RepositoryMonitorStore. A dedupe
// key, or a comment, command and head, that a command of the monitor
// already holds is refused with ErrConflict, and a command from a comment
// past a limit of its monitor, author or target with ErrCapacity.
func (s *Store) CreateCommandEvent(ctx context.Context, event *storagev1.CommandEvent) error {
	return writeRecord(ctx, s, "CreateCommandEvent", event, noPreparation,
		func(e *storagev1.CommandEvent, now time.Time) { fillCreatedAt(&e.CreatedAt, now) },
		func(ctx context.Context, tx pgx.Tx, e *storagev1.CommandEvent) error {
			var times timeArgs
			createdAt, processedAt := times.at(e.CreatedAt), times.optional(e.ProcessedAt)
			if times.err != nil {
				return times.err
			}
			if err := insertRecord(ctx, tx, "command event "+e.ID, `INSERT INTO command_events (`+commandEventColumns+`)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21,
					$22, $23, $24, $25, $26, $27)`,
				e.ID, e.MonitorNamespace, e.MonitorName, e.Repo, e.Kind, e.Number, e.Source, e.DeliveryID, e.Label,
				e.MonitorGeneration, e.DedupeKey, e.IdempotencyKey, e.CommentID, e.CommentURL, e.Author,
				e.AuthorAssociation, e.Permission, e.Command, e.Intent, e.HeadSHA, e.IssueSnapshotDigest, e.Status,
				e.StatusCommentID, e.CreatedRepairJobID, createdAt, processedAt, e.Error); err != nil {
				return err
			}
			return checkCommandCapacity(ctx, tx, e)
		})
}

// UpdateCommandEvent implements storagev1.RepositoryMonitorStore. A missing
// event is not an error, as in the SQLite engine.
func (s *Store) UpdateCommandEvent(ctx context.Context, event *storagev1.CommandEvent) error {
	return writeRecord(ctx, s, "UpdateCommandEvent", event, noPreparation,
		func(*storagev1.CommandEvent, time.Time) {},
		func(ctx context.Context, tx pgx.Tx, e *storagev1.CommandEvent) error {
			processedAt, err := encodeOptionalTime(e.ProcessedAt)
			if err != nil {
				return err
			}
			return updateRecord(ctx, tx, "command event "+e.ID, false, `UPDATE command_events
				SET repo = $3, kind = $4, number = $5, source = $6, delivery_id = $7, label = $8, monitor_generation = $9,
					dedupe_key = $10, idempotency_key = $11, comment_id = $12, comment_url = $13, author = $14,
					author_association = $15, permission = $16, command = $17, intent = $18, head_sha = $19,
					issue_snapshot_digest = $20, status = $21, status_comment_id = $22, created_repair_job_id = $23,
					processed_at = $24, error = $25
				WHERE monitor_namespace = $1 AND id = $2`,
				e.MonitorNamespace, e.ID, e.Repo, e.Kind, e.Number, e.Source, e.DeliveryID, e.Label, e.MonitorGeneration,
				e.DedupeKey, e.IdempotencyKey, e.CommentID, e.CommentURL, e.Author, e.AuthorAssociation, e.Permission,
				e.Command, e.Intent, e.HeadSHA, e.IssueSnapshotDigest, e.Status, e.StatusCommentID,
				e.CreatedRepairJobID, processedAt, e.Error)
		})
}

// GetCommandEvent implements storagev1.RepositoryMonitorStore.
func (s *Store) GetCommandEvent(ctx context.Context, namespace, id string) (*storagev1.CommandEvent, error) {
	return readMonitorRecord(ctx, s, "GetCommandEvent", scanCommandEvent,
		`SELECT `+commandEventColumns+` FROM command_events WHERE monitor_namespace = $1 AND id = $2`, namespace, id)
}

// ListCommandEvents implements storagev1.RepositoryMonitorStore: newest
// first, then by ID descending.
func (s *Store) ListCommandEvents(ctx context.Context, filter storagev1.CommandEventFilter) ([]storagev1.CommandEvent, string, error) {
	q := newMonitorQuery(`SELECT `+commandEventColumns+` FROM command_events`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "kind", filter.Kind)
	monitorFilter(q, "number", filter.Number)
	monitorFilter(q, "intent", filter.Intent)
	monitorFilter(q, "status", filter.Status)
	return readMonitorPage(ctx, s, "ListCommandEvents", q, "created_at DESC, id DESC", filter.Cursor, filter.Limit,
		scanCommandEvent)
}

const mutationColumns = `id, monitor_namespace, monitor_name, run_id, command_event_id, work_action_id,
	monitor_generation, operation, target_kind, target_number, target_sha, actor, reason, request_digest, github_url,
	github_request_id, external_id, status, error, pending_at, created_at, provenance_json`

func scanMutation(r rowScanner) (storagev1.GitHubMutationRecord, error) {
	var m storagev1.GitHubMutationRecord
	err := r.Scan(&m.ID, &m.MonitorNamespace, &m.MonitorName, &m.RunID, &m.CommandEventID, &m.WorkActionID,
		&m.MonitorGeneration, &m.Operation, &m.TargetKind, &m.TargetNumber, &m.TargetSHA, &m.Actor, &m.Reason,
		&m.RequestDigest, &m.GitHubURL, &m.GitHubRequestID, &m.ExternalID, &m.Status, &m.Error,
		optionalTimeColumn{&m.PendingAt}, timeColumn{&m.CreatedAt}, &m.ProvenanceJSON)
	return m, err
}

func validateMutation(m *storagev1.GitHubMutationRecord) error {
	if m.ID == "" || m.MonitorNamespace == "" || m.MonitorName == "" || m.Operation == "" {
		return storagev1.ValidationErrorf("github mutation record id, monitor namespace, monitor name, and operation are required")
	}
	return nil
}

// CreateGitHubMutationRecord implements storagev1.RepositoryMonitorStore.
func (s *Store) CreateGitHubMutationRecord(ctx context.Context, record *storagev1.GitHubMutationRecord) error {
	return writeRecord(ctx, s, "CreateGitHubMutationRecord", record, validateMutation,
		func(m *storagev1.GitHubMutationRecord, now time.Time) { fillCreatedAt(&m.CreatedAt, now) },
		func(ctx context.Context, tx pgx.Tx, m *storagev1.GitHubMutationRecord) error {
			var times timeArgs
			pendingAt, createdAt := times.optional(m.PendingAt), times.at(m.CreatedAt)
			if times.err != nil {
				return times.err
			}
			return insertRecord(ctx, tx, "github mutation record "+m.ID, `INSERT INTO github_mutation_records (`+
				mutationColumns+`) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
					$18, $19, $20, $21, $22)`,
				m.ID, m.MonitorNamespace, m.MonitorName, m.RunID, m.CommandEventID, m.WorkActionID, m.MonitorGeneration,
				m.Operation, m.TargetKind, m.TargetNumber, m.TargetSHA, m.Actor, m.Reason, m.RequestDigest, m.GitHubURL,
				m.GitHubRequestID, m.ExternalID, m.Status, m.Error, pendingAt, createdAt,
				m.ProvenanceJSON)
		})
}

// mutationUpdate is the result of an UpdateGitHubMutationRecord. A receipt
// recorded before schema version 14 has no provenance, as its record had
// none.
type mutationUpdate struct {
	ProvenanceJSON string
}

// UpdateGitHubMutationRecord implements storagev1.RepositoryMonitorStore:
// it replaces every field but the namespace, ID, creation time and
// provenance, and writes the stored provenance back into the record.
func (s *Store) UpdateGitHubMutationRecord(ctx context.Context, record *storagev1.GitHubMutationRecord) error {
	if record == nil {
		return storagev1.ValidationErrorf("UpdateGitHubMutationRecord requires a record")
	}
	m := *record
	updated, err := writeOperation(ctx, s, "UpdateGitHubMutationRecord", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (mutationUpdate, error) {
			if err := validateMutation(&m); err != nil {
				return mutationUpdate{}, err
			}
			pendingAt, err := encodeOptionalTime(m.PendingAt)
			if err != nil {
				return mutationUpdate{}, err
			}
			var stored mutationUpdate
			err = tx.QueryRow(ctx, `UPDATE github_mutation_records
				SET monitor_name = $3, run_id = $4, command_event_id = $5, work_action_id = $6, monitor_generation = $7,
					operation = $8, target_kind = $9, target_number = $10, target_sha = $11, actor = $12, reason = $13,
					request_digest = $14, github_url = $15, github_request_id = $16, external_id = $17, status = $18,
					error = $19, pending_at = $20
				WHERE monitor_namespace = $1 AND id = $2
				RETURNING provenance_json`,
				m.MonitorNamespace, m.ID, m.MonitorName, m.RunID, m.CommandEventID, m.WorkActionID, m.MonitorGeneration,
				m.Operation, m.TargetKind, m.TargetNumber, m.TargetSHA, m.Actor, m.Reason, m.RequestDigest, m.GitHubURL,
				m.GitHubRequestID, m.ExternalID, m.Status, m.Error, pendingAt).Scan(&stored.ProvenanceJSON)
			if errors.Is(err, pgx.ErrNoRows) {
				return mutationUpdate{}, storagev1.ErrNotFound
			}
			if err != nil {
				return mutationUpdate{}, fmt.Errorf("update github mutation record %s: %w", m.ID, err)
			}
			return stored, nil
		})
	if err != nil {
		return err
	}
	record.ProvenanceJSON = updated.ProvenanceJSON
	return nil
}

// GetGitHubMutationRecord implements storagev1.RepositoryMonitorStore.
func (s *Store) GetGitHubMutationRecord(ctx context.Context, namespace, id string) (*storagev1.GitHubMutationRecord, error) {
	return readMonitorRecord(ctx, s, "GetGitHubMutationRecord", scanMutation,
		`SELECT `+mutationColumns+` FROM github_mutation_records WHERE monitor_namespace = $1 AND id = $2`, namespace, id)
}

// ListGitHubMutationRecords implements storagev1.RepositoryMonitorStore:
// newest first, then by ID descending, in one namespace or, with
// AllNamespaces, in every namespace.
func (s *Store) ListGitHubMutationRecords(
	ctx context.Context, filter storagev1.GitHubMutationRecordFilter,
) ([]storagev1.GitHubMutationRecord, string, error) {
	selectSQL := `SELECT ` + mutationColumns + ` FROM github_mutation_records`
	q := newMonitorQuery(selectSQL, filter.Namespace)
	if filter.AllNamespaces {
		q = &monitorQuery{}
		q.sql.WriteString(selectSQL + ` WHERE true`)
	}
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "operation", filter.Operation)
	monitorFilter(q, "target_kind", filter.TargetKind)
	monitorFilter(q, "target_number", filter.TargetNumber)
	monitorFilter(q, "target_sha", filter.TargetSHA)
	monitorFilter(q, "status", filter.Status)
	return readMonitorPage(ctx, s, "ListGitHubMutationRecords", q, "created_at DESC, id DESC", filter.Cursor,
		filter.Limit, scanMutation)
}

const repairJobColumns = `id, monitor_namespace, monitor_name, repo, pr_number, intent, source, head_sha, base_sha,
	base_branch, phase, repair_count_pr, repair_count_head, validation_attempts, review_fix_attempts, task_name, branch,
	pushed_sha, last_error, created_at, updated_at, completed_at`

func scanRepairJob(r rowScanner) (storagev1.RepairJob, error) {
	var j storagev1.RepairJob
	err := r.Scan(&j.ID, &j.MonitorNamespace, &j.MonitorName, &j.Repo, &j.PRNumber, &j.Intent, &j.Source, &j.HeadSHA,
		&j.BaseSHA, &j.BaseBranch, &j.Phase, &j.RepairCountPR, &j.RepairCountHead, &j.ValidationAttempts,
		&j.ReviewFixAttempts, &j.TaskName, &j.Branch, &j.PushedSHA, &j.LastError, timeColumn{&j.CreatedAt},
		timeColumn{&j.UpdatedAt}, optionalTimeColumn{&j.CompletedAt})
	return j, err
}

// CreateRepairJob implements storagev1.RepositoryMonitorStore.
func (s *Store) CreateRepairJob(ctx context.Context, job *storagev1.RepairJob) error {
	return writeRecord(ctx, s, "CreateRepairJob", job, noPreparation,
		func(j *storagev1.RepairJob, now time.Time) {
			fillCreatedAt(&j.CreatedAt, now)
			j.UpdatedAt = now
		},
		func(ctx context.Context, tx pgx.Tx, j *storagev1.RepairJob) error {
			var times timeArgs
			createdAt, updatedAt, completedAt := times.at(j.CreatedAt), times.at(j.UpdatedAt), times.optional(j.CompletedAt)
			if times.err != nil {
				return times.err
			}
			return insertRecord(ctx, tx, "repair job "+j.ID, `INSERT INTO repair_jobs (`+repairJobColumns+`)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21,
					$22)`,
				j.ID, j.MonitorNamespace, j.MonitorName, j.Repo, j.PRNumber, j.Intent, j.Source, j.HeadSHA, j.BaseSHA,
				j.BaseBranch, j.Phase, j.RepairCountPR, j.RepairCountHead, j.ValidationAttempts, j.ReviewFixAttempts,
				j.TaskName, j.Branch, j.PushedSHA, j.LastError, createdAt, updatedAt, completedAt)
		})
}

// UpdateRepairJob implements storagev1.RepositoryMonitorStore. A missing job
// is not an error, as in the SQLite engine.
func (s *Store) UpdateRepairJob(ctx context.Context, job *storagev1.RepairJob) error {
	return writeRecord(ctx, s, "UpdateRepairJob", job, noPreparation,
		func(j *storagev1.RepairJob, now time.Time) { j.UpdatedAt = now },
		func(ctx context.Context, tx pgx.Tx, j *storagev1.RepairJob) error {
			var times timeArgs
			updatedAt, completedAt := times.at(j.UpdatedAt), times.optional(j.CompletedAt)
			if times.err != nil {
				return times.err
			}
			return updateRecord(ctx, tx, "repair job "+j.ID, false, `UPDATE repair_jobs
				SET repo = $3, pr_number = $4, intent = $5, source = $6, head_sha = $7, base_sha = $8, base_branch = $9,
					phase = $10, repair_count_pr = $11, repair_count_head = $12, validation_attempts = $13,
					review_fix_attempts = $14, task_name = $15, branch = $16, pushed_sha = $17, last_error = $18,
					updated_at = $19, completed_at = $20
				WHERE monitor_namespace = $1 AND id = $2`,
				j.MonitorNamespace, j.ID, j.Repo, j.PRNumber, j.Intent, j.Source, j.HeadSHA, j.BaseSHA, j.BaseBranch,
				j.Phase, j.RepairCountPR, j.RepairCountHead, j.ValidationAttempts, j.ReviewFixAttempts, j.TaskName,
				j.Branch, j.PushedSHA, j.LastError, updatedAt, completedAt)
		})
}

// GetRepairJob implements storagev1.RepositoryMonitorStore.
func (s *Store) GetRepairJob(ctx context.Context, namespace, id string) (*storagev1.RepairJob, error) {
	return readMonitorRecord(ctx, s, "GetRepairJob", scanRepairJob,
		`SELECT `+repairJobColumns+` FROM repair_jobs WHERE monitor_namespace = $1 AND id = $2`, namespace, id)
}

// ListRepairJobs implements storagev1.RepositoryMonitorStore: most recently
// updated first, then by ID descending.
func (s *Store) ListRepairJobs(ctx context.Context, filter storagev1.RepairJobFilter) ([]storagev1.RepairJob, string, error) {
	q := newMonitorQuery(`SELECT `+repairJobColumns+` FROM repair_jobs`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "repo", filter.Repo)
	monitorFilter(q, "pr_number", filter.PRNumber)
	monitorFilter(q, "intent", filter.Intent)
	monitorFilter(q, "phase", filter.Phase)
	return readMonitorPage(ctx, s, "ListRepairJobs", q, "updated_at DESC, id DESC", filter.Cursor, filter.Limit,
		scanRepairJob)
}

const monitorEventColumns = `id, monitor_namespace, monitor_name, run_id, item_kind, item_number, item_sha,
	event_type, actor, summary, metadata_json, created_at`

func scanMonitorEvent(r rowScanner) (storagev1.MonitorEvent, error) {
	var e storagev1.MonitorEvent
	err := r.Scan(&e.ID, &e.MonitorNamespace, &e.MonitorName, &e.RunID, &e.ItemKind, &e.ItemNumber, &e.ItemSHA,
		&e.EventType, &e.Actor, &e.Summary, &e.MetadataJSON, timeColumn{&e.CreatedAt})
	return e, err
}

// CreateMonitorEvent implements storagev1.RepositoryMonitorStore.
func (s *Store) CreateMonitorEvent(ctx context.Context, event *storagev1.MonitorEvent) error {
	return writeRecord(ctx, s, "CreateMonitorEvent", event,
		func(e *storagev1.MonitorEvent) error {
			if e.MetadataJSON == "" {
				e.MetadataJSON = "{}"
			}
			return nil
		},
		func(e *storagev1.MonitorEvent, now time.Time) { fillCreatedAt(&e.CreatedAt, now) },
		func(ctx context.Context, tx pgx.Tx, e *storagev1.MonitorEvent) error {
			createdAt, err := encodeTime(e.CreatedAt)
			if err != nil {
				return err
			}
			return insertRecord(ctx, tx, "monitor event "+e.ID, `INSERT INTO monitor_events (`+monitorEventColumns+`)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
				e.ID, e.MonitorNamespace, e.MonitorName, e.RunID, e.ItemKind, e.ItemNumber, e.ItemSHA, e.EventType,
				e.Actor, e.Summary, e.MetadataJSON, createdAt)
		})
}

// ListMonitorEvents implements storagev1.RepositoryMonitorStore: newest
// first, then by ID descending.
func (s *Store) ListMonitorEvents(ctx context.Context, filter storagev1.MonitorEventFilter) ([]storagev1.MonitorEvent, string, error) {
	q := newMonitorQuery(`SELECT `+monitorEventColumns+` FROM monitor_events`, filter.Namespace)
	monitorFilter(q, "id", filter.ID)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "run_id", filter.RunID)
	monitorFilter(q, "item_kind", filter.ItemKind)
	monitorFilter(q, "item_number", filter.ItemNumber)
	monitorFilter(q, "event_type", filter.EventType)
	return readMonitorPage(ctx, s, "ListMonitorEvents", q, "created_at DESC, id DESC", filter.Cursor, filter.Limit,
		scanMonitorEvent)
}
