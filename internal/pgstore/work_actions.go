package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// Work actions are a monitor's durable workflow steps. An active action
// (queued, leased, running or retry_pending) holds its dedupe key; the
// unique index on active keys decides which of two actions with one key is
// created. A lease is a field the caller replaces with UpdateWorkAction; the
// store judges no lease expiry itself.

const workActionColumns = `id, monitor_namespace, monitor_name, run_id, command_event_id, monitor_generation,
	target_kind, target_number, target_sha, target_snapshot_digest, intent, desired_action, depends_on_action_id,
	dedupe_key, idempotency_key, status, phase, attempt, lease_owner, lease_expires_at, task_name, blocked_reason,
	error, artifact_ids, payload_digest, metadata_json, created_at, updated_at, completed_at`

func scanWorkAction(r rowScanner) (storagev1.WorkAction, error) {
	var a storagev1.WorkAction
	err := r.Scan(&a.ID, &a.MonitorNamespace, &a.MonitorName, &a.RunID, &a.CommandEventID, &a.MonitorGeneration,
		&a.TargetKind, &a.TargetNumber, &a.TargetSHA, &a.TargetSnapshotDigest, &a.Intent, &a.DesiredAction,
		&a.DependsOnActionID, &a.DedupeKey, &a.IdempotencyKey, &a.Status, &a.Phase, &a.Attempt, &a.LeaseOwner,
		optionalTimeColumn{&a.LeaseExpiresAt}, &a.TaskName, &a.BlockedReason, &a.Error, &a.ArtifactIDs,
		&a.PayloadDigest, &a.MetadataJSON, timeColumn{&a.CreatedAt}, timeColumn{&a.UpdatedAt},
		optionalTimeColumn{&a.CompletedAt})
	return a, err
}

func defaultMetadata(a *storagev1.WorkAction) error {
	if a.MetadataJSON == "" {
		a.MetadataJSON = "{}"
	}
	return nil
}

// CreateWorkAction implements storagev1.RepositoryMonitorStore. A reused ID,
// or a dedupe key an active action of the monitor holds, is refused with
// ErrConflict.
func (s *Store) CreateWorkAction(ctx context.Context, action *storagev1.WorkAction) error {
	return writeRecord(ctx, s, "CreateWorkAction", action,
		func(a *storagev1.WorkAction) error {
			if a.ID == "" || a.MonitorNamespace == "" || a.MonitorName == "" || a.Status == "" {
				return storagev1.ValidationErrorf("work action id, monitor namespace, monitor name, and status are required")
			}
			return defaultMetadata(a)
		},
		func(a *storagev1.WorkAction, now time.Time) {
			if a.CreatedAt.IsZero() {
				a.CreatedAt = now
			}
			a.UpdatedAt = now
		},
		func(ctx context.Context, tx pgx.Tx, a *storagev1.WorkAction) error {
			var times timeArgs
			leaseExpiresAt, createdAt, updatedAt, completedAt := times.optional(a.LeaseExpiresAt), times.at(a.CreatedAt),
				times.at(a.UpdatedAt), times.optional(a.CompletedAt)
			if times.err != nil {
				return times.err
			}
			return insertRecord(ctx, tx, "work action "+a.ID, `INSERT INTO work_actions (`+workActionColumns+`)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21,
					$22, $23, $24, $25, $26, $27, $28, $29)`,
				a.ID, a.MonitorNamespace, a.MonitorName, a.RunID, a.CommandEventID, a.MonitorGeneration, a.TargetKind,
				a.TargetNumber, a.TargetSHA, a.TargetSnapshotDigest, a.Intent, a.DesiredAction, a.DependsOnActionID,
				a.DedupeKey, a.IdempotencyKey, a.Status, a.Phase, a.Attempt, a.LeaseOwner, leaseExpiresAt, a.TaskName,
				a.BlockedReason, a.Error, a.ArtifactIDs, a.PayloadDigest, a.MetadataJSON, createdAt, updatedAt, completedAt)
		})
}

// UpdateWorkAction implements storagev1.RepositoryMonitorStore: it replaces
// every field but the creation time. Reopening an action under a dedupe key
// another active action holds is refused with ErrConflict.
func (s *Store) UpdateWorkAction(ctx context.Context, action *storagev1.WorkAction) error {
	return writeRecord(ctx, s, "UpdateWorkAction", action, defaultMetadata,
		func(a *storagev1.WorkAction, now time.Time) { a.UpdatedAt = now },
		func(ctx context.Context, tx pgx.Tx, a *storagev1.WorkAction) error {
			var times timeArgs
			leaseExpiresAt, updatedAt, completedAt := times.optional(a.LeaseExpiresAt), times.at(a.UpdatedAt),
				times.optional(a.CompletedAt)
			if times.err != nil {
				return times.err
			}
			return updateRecord(ctx, tx, "work action "+a.ID, true, `UPDATE work_actions SET run_id = $3,
					command_event_id = $4, monitor_generation = $5, target_kind = $6, target_number = $7, target_sha = $8,
					target_snapshot_digest = $9, intent = $10, desired_action = $11, depends_on_action_id = $12,
					dedupe_key = $13, idempotency_key = $14, status = $15, phase = $16, attempt = $17, lease_owner = $18,
					lease_expires_at = $19, task_name = $20, blocked_reason = $21, error = $22, artifact_ids = $23,
					payload_digest = $24, metadata_json = $25, updated_at = $26, completed_at = $27
				WHERE monitor_namespace = $1 AND id = $2`,
				a.MonitorNamespace, a.ID, a.RunID, a.CommandEventID, a.MonitorGeneration, a.TargetKind, a.TargetNumber,
				a.TargetSHA, a.TargetSnapshotDigest, a.Intent, a.DesiredAction, a.DependsOnActionID, a.DedupeKey,
				a.IdempotencyKey, a.Status, a.Phase, a.Attempt, a.LeaseOwner, leaseExpiresAt, a.TaskName,
				a.BlockedReason, a.Error, a.ArtifactIDs, a.PayloadDigest, a.MetadataJSON, updatedAt, completedAt)
		})
}

// GetWorkAction implements storagev1.RepositoryMonitorStore.
func (s *Store) GetWorkAction(ctx context.Context, namespace, id string) (*storagev1.WorkAction, error) {
	return readMonitorRecord(ctx, s, "GetWorkAction", scanWorkAction,
		`SELECT `+workActionColumns+` FROM work_actions WHERE monitor_namespace = $1 AND id = $2`, namespace, id)
}

// ListWorkActions implements storagev1.RepositoryMonitorStore: most recently
// updated first, then by ID descending.
func (s *Store) ListWorkActions(ctx context.Context, filter storagev1.WorkActionFilter) ([]storagev1.WorkAction, string, error) {
	q := newMonitorQuery(`SELECT `+workActionColumns+` FROM work_actions`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "target_kind", filter.TargetKind)
	monitorFilter(q, "target_number", filter.TargetNumber)
	monitorFilter(q, "target_sha", filter.TargetSHA)
	monitorFilter(q, "intent", filter.Intent)
	monitorFilter(q, "desired_action", filter.DesiredAction)
	monitorFilter(q, "status", filter.Status)
	monitorFilter(q, "run_id", filter.RunID)
	monitorFilter(q, "command_event_id", filter.CommandEventID)
	monitorFilter(q, "task_name", filter.TaskName)
	monitorFilter(q, "dedupe_key", filter.DedupeKey)
	return readMonitorPage(ctx, s, "ListWorkActions", q, "updated_at DESC, id DESC", filter.Cursor, filter.Limit,
		scanWorkAction)
}

// CancelWorkActions implements storagev1.RepositoryMonitorStore: it cancels
// the active actions of one target, except exceptActionID, and returns how
// many it cancelled.
func (s *Store) CancelWorkActions(
	ctx context.Context, namespace, monitorName, targetKind string, targetNumber int64, reason, exceptActionID string,
) (int, error) {
	return writeOperation(ctx, s, "CancelWorkActions", nil, func(ctx context.Context, tx pgx.Tx, now time.Time) (int, error) {
		stamp, err := encodeTime(now)
		if err != nil {
			return 0, err
		}
		tag, err := tx.Exec(ctx, `UPDATE work_actions
			SET status = 'cancelled', blocked_reason = $1, error = '', completed_at = $2, updated_at = $2
			WHERE monitor_namespace = $3 AND monitor_name = $4 AND target_kind = $5 AND target_number = $6 AND id <> $7
				AND status IN ('queued', 'leased', 'running', 'retry_pending')`,
			reason, stamp, namespace, monitorName, targetKind, targetNumber, exceptActionID)
		if err != nil {
			return 0, fmt.Errorf("cancel work actions: %w", err)
		}
		return int(tag.RowsAffected()), nil
	})
}

// MarkWorkActionRetryPending implements storagev1.RepositoryMonitorStore. It
// locks the action's row and decides on its status there, so a completion
// that commits first is seen and never undone, and one that comes later
// waits for the park.
func (s *Store) MarkWorkActionRetryPending(ctx context.Context, request storagev1.MarkWorkActionRetryPendingRequest) (bool, error) {
	return writeOperation(ctx, s, "MarkWorkActionRetryPending", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (bool, error) {
			var status string
			err := tx.QueryRow(ctx, `SELECT status FROM work_actions WHERE monitor_namespace = $1 AND id = $2
				FOR NO KEY UPDATE`, request.Namespace, request.ID).Scan(&status)
			if errors.Is(err, pgx.ErrNoRows) {
				return false, storagev1.ErrNotFound
			}
			if err != nil {
				return false, fmt.Errorf("lock work action %s/%s: %w", request.Namespace, request.ID, err)
			}
			if !storagev1.IsWorkActionActive(status) {
				return false, nil
			}
			stamp, err := encodeTime(now)
			if err != nil {
				return false, err
			}
			if _, err := tx.Exec(ctx, `UPDATE work_actions SET status = 'retry_pending', phase = 'retry_pending',
					run_id = $3, blocked_reason = $4, error = $5, completed_at = NULL, updated_at = $6
				WHERE monitor_namespace = $1 AND id = $2`,
				request.Namespace, request.ID, request.RunID, request.BlockedReason, request.Error, stamp); err != nil {
				return false, fmt.Errorf("park work action %s/%s: %w", request.Namespace, request.ID, err)
			}
			return true, nil
		})
}

const implementationJobColumns = `id, monitor_namespace, monitor_name, repo, issue_number, plan_id, snapshot_digest,
	phase, attempt, branch, patch_artifact_id, pr_number, validation_state, task_name, mutation_task_name,
	command_event_id, work_action_id, monitor_generation, error, created_at, updated_at, completed_at`

func scanImplementationJob(r rowScanner) (storagev1.ImplementationJob, error) {
	var j storagev1.ImplementationJob
	err := r.Scan(&j.ID, &j.MonitorNamespace, &j.MonitorName, &j.Repo, &j.IssueNumber, &j.PlanID, &j.SnapshotDigest,
		&j.Phase, &j.Attempt, &j.Branch, &j.PatchArtifactID, &j.PRNumber, &j.ValidationState, &j.TaskName,
		&j.MutationTaskName, &j.CommandEventID, &j.WorkActionID, &j.MonitorGeneration, &j.Error,
		timeColumn{&j.CreatedAt}, timeColumn{&j.UpdatedAt}, optionalTimeColumn{&j.CompletedAt})
	return j, err
}

// CreateImplementationJob implements storagev1.RepositoryMonitorStore.
func (s *Store) CreateImplementationJob(ctx context.Context, job *storagev1.ImplementationJob) error {
	return writeRecord(ctx, s, "CreateImplementationJob", job,
		func(j *storagev1.ImplementationJob) error {
			if j.ID == "" || j.MonitorNamespace == "" || j.MonitorName == "" {
				return storagev1.ValidationErrorf("implementation job id, monitor namespace, and monitor name are required")
			}
			return nil
		},
		func(j *storagev1.ImplementationJob, now time.Time) {
			if j.CreatedAt.IsZero() {
				j.CreatedAt = now
			}
			j.UpdatedAt = now
		},
		func(ctx context.Context, tx pgx.Tx, j *storagev1.ImplementationJob) error {
			var times timeArgs
			createdAt, updatedAt, completedAt := times.at(j.CreatedAt), times.at(j.UpdatedAt), times.optional(j.CompletedAt)
			if times.err != nil {
				return times.err
			}
			return insertRecord(ctx, tx, "implementation job "+j.ID, `INSERT INTO implementation_jobs (`+
				implementationJobColumns+`) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
					$16, $17, $18, $19, $20, $21, $22)`,
				j.ID, j.MonitorNamespace, j.MonitorName, j.Repo, j.IssueNumber, j.PlanID, j.SnapshotDigest, j.Phase,
				j.Attempt, j.Branch, j.PatchArtifactID, j.PRNumber, j.ValidationState, j.TaskName, j.MutationTaskName,
				j.CommandEventID, j.WorkActionID, j.MonitorGeneration, j.Error, createdAt, updatedAt, completedAt)
		})
}

// UpdateImplementationJob implements storagev1.RepositoryMonitorStore.
func (s *Store) UpdateImplementationJob(ctx context.Context, job *storagev1.ImplementationJob) error {
	return writeRecord(ctx, s, "UpdateImplementationJob", job, noPreparation,
		func(j *storagev1.ImplementationJob, now time.Time) { j.UpdatedAt = now },
		func(ctx context.Context, tx pgx.Tx, j *storagev1.ImplementationJob) error {
			var times timeArgs
			updatedAt, completedAt := times.at(j.UpdatedAt), times.optional(j.CompletedAt)
			if times.err != nil {
				return times.err
			}
			return updateRecord(ctx, tx, "implementation job "+j.ID, true, `UPDATE implementation_jobs SET repo = $3,
					issue_number = $4, plan_id = $5, snapshot_digest = $6, phase = $7, attempt = $8, branch = $9,
					patch_artifact_id = $10, pr_number = $11, validation_state = $12, task_name = $13,
					mutation_task_name = $14, command_event_id = $15, work_action_id = $16, monitor_generation = $17,
					error = $18, updated_at = $19, completed_at = $20
				WHERE monitor_namespace = $1 AND id = $2`,
				j.MonitorNamespace, j.ID, j.Repo, j.IssueNumber, j.PlanID, j.SnapshotDigest, j.Phase, j.Attempt,
				j.Branch, j.PatchArtifactID, j.PRNumber, j.ValidationState, j.TaskName, j.MutationTaskName,
				j.CommandEventID, j.WorkActionID, j.MonitorGeneration, j.Error, updatedAt, completedAt)
		})
}

// GetImplementationJob implements storagev1.RepositoryMonitorStore.
func (s *Store) GetImplementationJob(ctx context.Context, namespace, id string) (*storagev1.ImplementationJob, error) {
	return readMonitorRecord(ctx, s, "GetImplementationJob", scanImplementationJob,
		`SELECT `+implementationJobColumns+` FROM implementation_jobs WHERE monitor_namespace = $1 AND id = $2`,
		namespace, id)
}

// ListImplementationJobs implements storagev1.RepositoryMonitorStore: most
// recently updated first, then by ID descending. Phases and
// ExcludeWorkActionStatuses are CountImplementationJobs filters, as in the
// SQLite engine.
func (s *Store) ListImplementationJobs(
	ctx context.Context, filter storagev1.ImplementationJobFilter,
) ([]storagev1.ImplementationJob, string, error) {
	q := newMonitorQuery(`SELECT `+implementationJobColumns+` FROM implementation_jobs`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "repo", filter.Repo)
	monitorFilter(q, "issue_number", filter.IssueNumber)
	monitorFilter(q, "phase", filter.Phase)
	monitorFilter(q, "task_name", filter.TaskName)
	return readMonitorPage(ctx, s, "ListImplementationJobs", q, "updated_at DESC, id DESC", filter.Cursor, filter.Limit,
		scanImplementationJob)
}

// CountImplementationJobs implements storagev1.RepositoryMonitorStore. With
// ExcludeWorkActionStatuses, a job whose linked work action has one of those
// statuses is left out; a job without a linked or stored action counts.
func (s *Store) CountImplementationJobs(ctx context.Context, filter storagev1.ImplementationJobFilter) (int, error) {
	q := &monitorQuery{}
	q.sql.WriteString(`SELECT count(*) FROM implementation_jobs j`)
	if len(filter.ExcludeWorkActionStatuses) > 0 {
		q.sql.WriteString(` LEFT JOIN work_actions a ON a.monitor_namespace = j.monitor_namespace AND a.id = j.work_action_id`)
	}
	q.sql.WriteString(` WHERE j.monitor_namespace = ` + q.arg(filter.Namespace))
	monitorFilter(q, "j.monitor_name", filter.MonitorName)
	monitorFilter(q, "j.repo", filter.Repo)
	monitorFilter(q, "j.issue_number", filter.IssueNumber)
	monitorFilter(q, "j.phase", filter.Phase)
	if len(filter.Phases) > 0 {
		q.sql.WriteString(` AND j.phase = ANY(` + q.arg(filter.Phases) + `::text[])`)
	}
	monitorFilter(q, "j.task_name", filter.TaskName)
	if len(filter.ExcludeWorkActionStatuses) > 0 {
		q.sql.WriteString(` AND (j.work_action_id = '' OR a.id IS NULL OR a.status <> ALL(` +
			q.arg(filter.ExcludeWorkActionStatuses) + `::text[]))`)
	}
	var count int64
	err := s.read(ctx, "CountImplementationJobs", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, q.sql.String(), q.args...).Scan(&count); err != nil {
			return fmt.Errorf("count implementation jobs: %w", err)
		}
		return nil
	})
	return int(count), err
}
