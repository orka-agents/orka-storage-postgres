package pgstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// A repository monitor owns the runs, items, work actions and workflow
// records of its namespace and name. Changing the monitor's identity (UID,
// repository or branch) or deleting it removes them, except recorded
// readiness statuses, which peer monitors still recognize.

// monitorDependentDeletes remove the records a monitor owns.
var monitorDependentDeletes = []string{
	`DELETE FROM monitor_runs WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM monitor_items WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM work_actions WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM action_records WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM review_records WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM review_publish_records WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM command_events WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM implementation_jobs WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM github_mutation_records WHERE monitor_namespace = $1 AND monitor_name = $2
		AND (operation <> 'readiness_status' OR external_id = '')`,
	`DELETE FROM repair_jobs WHERE monitor_namespace = $1 AND monitor_name = $2`,
	`DELETE FROM monitor_events WHERE monitor_namespace = $1 AND monitor_name = $2`,
}

func deleteMonitorDependents(ctx context.Context, tx pgx.Tx, namespace, name string) (int64, error) {
	var deleted int64
	for _, statement := range monitorDependentDeletes {
		tag, err := tx.Exec(ctx, statement, namespace, name)
		if err != nil {
			return 0, fmt.Errorf("delete the records of repository monitor %s/%s: %w", namespace, name, err)
		}
		deleted += tag.RowsAffected()
	}
	return deleted, nil
}

// UpsertRepositoryMonitor implements storagev1.RepositoryMonitorStore. It
// locks the stored monitor, so a change of identity and the removal of the
// old identity's records take effect together.
func (s *Store) UpsertRepositoryMonitor(ctx context.Context, monitor *storagev1.RepositoryMonitorRecord) error {
	return writeRecord(ctx, s, "UpsertRepositoryMonitor", monitor,
		func(m *storagev1.RepositoryMonitorRecord) error {
			if m.Namespace == "" || m.Name == "" {
				return storagev1.ValidationErrorf("repository monitor namespace and name are required")
			}
			return nil
		},
		func(m *storagev1.RepositoryMonitorRecord, now time.Time) {
			if m.CreatedAt.IsZero() {
				m.CreatedAt = now
			}
			m.UpdatedAt = now
		},
		func(ctx context.Context, tx pgx.Tx, m *storagev1.RepositoryMonitorRecord) error {
			var existing storagev1.RepositoryMonitorRecord
			err := tx.QueryRow(ctx, `SELECT uid, repo_url, owner, repository, branch FROM repository_monitors
				WHERE namespace = $1 AND name = $2 FOR UPDATE`, m.Namespace, m.Name).Scan(
				&existing.UID, &existing.RepoURL, &existing.Owner, &existing.Repository, &existing.Branch)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
			case err != nil:
				return fmt.Errorf("read repository monitor %s/%s: %w", m.Namespace, m.Name, err)
			case existing.UID != m.UID || existing.RepoURL != m.RepoURL || existing.Owner != m.Owner ||
				existing.Repository != m.Repository || existing.Branch != m.Branch:
				if _, err := deleteMonitorDependents(ctx, tx, m.Namespace, m.Name); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `DELETE FROM repository_monitors WHERE namespace = $1 AND name = $2`,
					m.Namespace, m.Name); err != nil {
					return fmt.Errorf("replace repository monitor %s/%s: %w", m.Namespace, m.Name, err)
				}
			}
			var times timeArgs
			createdAt, updatedAt := times.at(m.CreatedAt), times.at(m.UpdatedAt)
			if times.err != nil {
				return times.err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO repository_monitors
				(namespace, name, uid, repo_url, owner, repository, branch, generation, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
				ON CONFLICT (namespace, name) DO UPDATE SET uid = EXCLUDED.uid, repo_url = EXCLUDED.repo_url,
					owner = EXCLUDED.owner, repository = EXCLUDED.repository, branch = EXCLUDED.branch,
					generation = EXCLUDED.generation, updated_at = EXCLUDED.updated_at`,
				m.Namespace, m.Name, m.UID, m.RepoURL, m.Owner, m.Repository, m.Branch, m.Generation,
				createdAt, updatedAt); err != nil {
				return fmt.Errorf("save repository monitor %s/%s: %w", m.Namespace, m.Name, err)
			}
			return nil
		})
}

// GetRepositoryMonitor implements storagev1.RepositoryMonitorStore.
func (s *Store) GetRepositoryMonitor(ctx context.Context, namespace, name string) (*storagev1.RepositoryMonitorRecord, error) {
	return readMonitorRecord(ctx, s, "GetRepositoryMonitor", func(r rowScanner) (storagev1.RepositoryMonitorRecord, error) {
		var m storagev1.RepositoryMonitorRecord
		err := r.Scan(&m.Namespace, &m.Name, &m.UID, &m.RepoURL, &m.Owner, &m.Repository, &m.Branch, &m.Generation,
			timeColumn{&m.CreatedAt}, timeColumn{&m.UpdatedAt})
		return m, err
	}, `SELECT namespace, name, uid, repo_url, owner, repository, branch, generation, created_at, updated_at
		FROM repository_monitors WHERE namespace = $1 AND name = $2`, namespace, name)
}

// DeleteRepositoryMonitor implements storagev1.RepositoryMonitorStore. It
// returns ErrNotFound when neither the monitor nor any record it owns was
// there.
func (s *Store) DeleteRepositoryMonitor(ctx context.Context, namespace, name string) error {
	_, err := writeOperation(ctx, s, "DeleteRepositoryMonitor", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			tag, err := tx.Exec(ctx, `DELETE FROM repository_monitors WHERE namespace = $1 AND name = $2`, namespace, name)
			if err != nil {
				return noResult{}, fmt.Errorf("delete repository monitor %s/%s: %w", namespace, name, err)
			}
			dependents, err := deleteMonitorDependents(ctx, tx, namespace, name)
			if err != nil {
				return noResult{}, err
			}
			if tag.RowsAffected()+dependents == 0 {
				return noResult{}, storagev1.ErrNotFound
			}
			return noResult{}, nil
		})
	return err
}

const monitorRunColumns = `id, monitor_namespace, monitor_name, trigger, target_kind, target_number, target_sha,
	command_event_id, phase, started_at, completed_at, selected_count, created_task_count, skipped_count, error`

func scanMonitorRun(r rowScanner) (storagev1.MonitorRun, error) {
	var run storagev1.MonitorRun
	err := r.Scan(&run.ID, &run.MonitorNamespace, &run.MonitorName, &run.Trigger, &run.TargetKind, &run.TargetNumber,
		&run.TargetSHA, &run.CommandEventID, &run.Phase, timeColumn{&run.StartedAt}, optionalTimeColumn{&run.CompletedAt},
		&run.SelectedCount, &run.CreatedTaskCount, &run.SkippedCount, &run.Error)
	return run, err
}

// monitorRunTimesUTC moves a run's times to UTC, as they are stored.
func monitorRunTimesUTC(run *storagev1.MonitorRun) {
	run.StartedAt = run.StartedAt.UTC()
	if run.CompletedAt != nil {
		completed := run.CompletedAt.UTC()
		run.CompletedAt = &completed
	}
}

// CreateMonitorRun implements storagev1.RepositoryMonitorStore. A monitor
// has at most one running run; a second one is refused with ErrConflict.
// Which of two concurrent runs starts is decided by the unique index on
// running runs, so the loser fails or retries and then finds the winner.
func (s *Store) CreateMonitorRun(ctx context.Context, run *storagev1.MonitorRun) error {
	return writeRecord(ctx, s, "CreateMonitorRun", run,
		func(run *storagev1.MonitorRun) error {
			if run.ID == "" || run.MonitorNamespace == "" || run.MonitorName == "" {
				return storagev1.ValidationErrorf("monitor run id, namespace, and monitor name are required")
			}
			if run.Phase == "" {
				run.Phase = "queued"
			}
			return nil
		},
		func(run *storagev1.MonitorRun, now time.Time) {
			if run.StartedAt.IsZero() {
				run.StartedAt = now
			}
			monitorRunTimesUTC(run)
		},
		func(ctx context.Context, tx pgx.Tx, run *storagev1.MonitorRun) error {
			var times timeArgs
			startedAt, completedAt := times.at(run.StartedAt), times.optional(run.CompletedAt)
			if times.err != nil {
				return times.err
			}
			return insertRecord(ctx, tx, "monitor run "+run.ID, `INSERT INTO monitor_runs (`+monitorRunColumns+`)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
				run.ID, run.MonitorNamespace, run.MonitorName, run.Trigger, run.TargetKind, run.TargetNumber, run.TargetSHA,
				run.CommandEventID, run.Phase, startedAt, completedAt, run.SelectedCount, run.CreatedTaskCount,
				run.SkippedCount, run.Error)
		})
}

// UpdateMonitorRun implements storagev1.RepositoryMonitorStore. Moving a run
// to running while another run of its monitor is running is refused with
// ErrConflict. A missing run is not an error, as in the SQLite engine.
func (s *Store) UpdateMonitorRun(ctx context.Context, run *storagev1.MonitorRun) error {
	return writeRecord(ctx, s, "UpdateMonitorRun", run, noPreparation,
		func(run *storagev1.MonitorRun, _ time.Time) { monitorRunTimesUTC(run) },
		func(ctx context.Context, tx pgx.Tx, run *storagev1.MonitorRun) error {
			var times timeArgs
			startedAt, completedAt := times.at(run.StartedAt), times.optional(run.CompletedAt)
			if times.err != nil {
				return times.err
			}
			return updateRecord(ctx, tx, "monitor run "+run.ID, false, `UPDATE monitor_runs
				SET trigger = $3, target_kind = $4, target_number = $5, target_sha = $6, command_event_id = $7, phase = $8,
					started_at = $9, completed_at = $10, selected_count = $11, created_task_count = $12,
					skipped_count = $13, error = $14
				WHERE monitor_namespace = $1 AND id = $2`,
				run.MonitorNamespace, run.ID, run.Trigger, run.TargetKind, run.TargetNumber, run.TargetSHA,
				run.CommandEventID, run.Phase, startedAt, completedAt, run.SelectedCount, run.CreatedTaskCount,
				run.SkippedCount, run.Error)
		})
}

// GetMonitorRun implements storagev1.RepositoryMonitorStore.
func (s *Store) GetMonitorRun(ctx context.Context, namespace, id string) (*storagev1.MonitorRun, error) {
	return readMonitorRecord(ctx, s, "GetMonitorRun", scanMonitorRun,
		`SELECT `+monitorRunColumns+` FROM monitor_runs WHERE monitor_namespace = $1 AND id = $2`, namespace, id)
}

// ListMonitorRuns implements storagev1.RepositoryMonitorStore: newest
// first by start time and then ID, or oldest first.
func (s *Store) ListMonitorRuns(ctx context.Context, filter storagev1.MonitorRunFilter) ([]storagev1.MonitorRun, string, error) {
	q := newMonitorQuery(`SELECT `+monitorRunColumns+` FROM monitor_runs`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "trigger", filter.Trigger)
	monitorFilter(q, "target_kind", filter.TargetKind)
	monitorFilter(q, "target_number", filter.TargetNumber)
	monitorFilter(q, "target_sha", filter.TargetSHA)
	monitorFilter(q, "phase", filter.Phase)
	orderBy := "started_at DESC, id DESC"
	if filter.OldestFirst {
		orderBy = "started_at, id"
	}
	return readMonitorPage(ctx, s, "ListMonitorRuns", q, orderBy, filter.Cursor, filter.Limit, scanMonitorRun)
}

const monitorItemColumns = `monitor_namespace, monitor_name, kind, item_key, number, sha, title, body, html_url, author,
	state, labels_json, snapshot_digest, github_updated_at, workflow_phase, linked_pr_number, last_command_id,
	last_command_intent, last_action_id, last_action_kind, last_action_task_name, base_branch, head_branch, head_sha,
	base_sha, draft, mergeable_state, ci_state, skip_reason, last_review_id, last_reviewed_head_sha, last_verdict,
	repair_state, automerge_state, status_comment_id, status_comment_url, last_publish_id, last_publish_phase,
	last_publish_reason, last_publish_url, updated_at, last_seen_at`

func scanMonitorItem(r rowScanner) (storagev1.MonitorItem, error) {
	var item storagev1.MonitorItem
	err := r.Scan(&item.MonitorNamespace, &item.MonitorName, &item.Kind, &item.ItemKey, &item.Number, &item.SHA,
		&item.Title, &item.Body, &item.HTMLURL, &item.Author, &item.State, &item.LabelsJSON, &item.SnapshotDigest,
		timeColumn{&item.GitHubUpdatedAt}, &item.WorkflowPhase, &item.LinkedPRNumber, &item.LastCommandID,
		&item.LastCommandIntent, &item.LastActionID, &item.LastActionKind, &item.LastActionTaskName, &item.BaseBranch,
		&item.HeadBranch, &item.HeadSHA, &item.BaseSHA, &item.Draft, &item.MergeableState, &item.CIState,
		&item.SkipReason, &item.LastReviewID, &item.LastReviewedHeadSHA, &item.LastVerdict, &item.RepairState,
		&item.AutomergeState, &item.StatusCommentID, &item.StatusCommentURL, &item.LastPublishID,
		&item.LastPublishPhase, &item.LastPublishReason, &item.LastPublishURL, timeColumn{&item.UpdatedAt},
		timeColumn{&item.LastSeenAt})
	return item, err
}

// monitorItemKey is an item's durable key: the key it carries, a commit's
// SHA, or its number.
func monitorItemKey(item *storagev1.MonitorItem) string {
	switch {
	case item.ItemKey != "":
		return item.ItemKey
	case item.Kind == "commit" && item.SHA != "":
		return item.SHA
	case item.Number != 0:
		return strconv.FormatInt(item.Number, 10)
	default:
		return item.SHA
	}
}

// UpsertMonitorItem implements storagev1.RepositoryMonitorStore. It writes
// the item's key, times and default labels back into item.
func (s *Store) UpsertMonitorItem(ctx context.Context, item *storagev1.MonitorItem) error {
	return writeRecord(ctx, s, "UpsertMonitorItem", item,
		func(item *storagev1.MonitorItem) error {
			item.ItemKey = monitorItemKey(item)
			if item.MonitorNamespace == "" || item.MonitorName == "" || item.Kind == "" || item.ItemKey == "" {
				return storagev1.ValidationErrorf("monitor item namespace, monitor name, kind, and item key are required")
			}
			if item.LabelsJSON == "" {
				item.LabelsJSON = "[]"
			}
			return nil
		},
		func(item *storagev1.MonitorItem, now time.Time) {
			if item.LastSeenAt.IsZero() {
				item.LastSeenAt = now
			}
			item.UpdatedAt = now
			if item.GitHubUpdatedAt.IsZero() {
				item.GitHubUpdatedAt = now
			}
		},
		func(ctx context.Context, tx pgx.Tx, item *storagev1.MonitorItem) error {
			var times timeArgs
			githubUpdatedAt, updatedAt, lastSeenAt := times.at(item.GitHubUpdatedAt), times.at(item.UpdatedAt),
				times.at(item.LastSeenAt)
			if times.err != nil {
				return times.err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO monitor_items (`+monitorItemColumns+`)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21,
					$22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42)
				ON CONFLICT (monitor_namespace, monitor_name, kind, item_key) DO UPDATE SET
					number = EXCLUDED.number, sha = EXCLUDED.sha, title = EXCLUDED.title, body = EXCLUDED.body,
					html_url = EXCLUDED.html_url, author = EXCLUDED.author, state = EXCLUDED.state,
					labels_json = EXCLUDED.labels_json, snapshot_digest = EXCLUDED.snapshot_digest,
					github_updated_at = EXCLUDED.github_updated_at, workflow_phase = EXCLUDED.workflow_phase,
					linked_pr_number = EXCLUDED.linked_pr_number, last_command_id = EXCLUDED.last_command_id,
					last_command_intent = EXCLUDED.last_command_intent, last_action_id = EXCLUDED.last_action_id,
					last_action_kind = EXCLUDED.last_action_kind, last_action_task_name = EXCLUDED.last_action_task_name,
					base_branch = EXCLUDED.base_branch, head_branch = EXCLUDED.head_branch, head_sha = EXCLUDED.head_sha,
					base_sha = EXCLUDED.base_sha, draft = EXCLUDED.draft, mergeable_state = EXCLUDED.mergeable_state,
					ci_state = EXCLUDED.ci_state, skip_reason = EXCLUDED.skip_reason,
					last_review_id = EXCLUDED.last_review_id, last_reviewed_head_sha = EXCLUDED.last_reviewed_head_sha,
					last_verdict = EXCLUDED.last_verdict, repair_state = EXCLUDED.repair_state,
					automerge_state = EXCLUDED.automerge_state, status_comment_id = EXCLUDED.status_comment_id,
					status_comment_url = EXCLUDED.status_comment_url, last_publish_id = EXCLUDED.last_publish_id,
					last_publish_phase = EXCLUDED.last_publish_phase, last_publish_reason = EXCLUDED.last_publish_reason,
					last_publish_url = EXCLUDED.last_publish_url, updated_at = EXCLUDED.updated_at,
					last_seen_at = EXCLUDED.last_seen_at`,
				item.MonitorNamespace, item.MonitorName, item.Kind, item.ItemKey, item.Number, item.SHA, item.Title,
				item.Body, item.HTMLURL, item.Author, item.State, item.LabelsJSON, item.SnapshotDigest, githubUpdatedAt,
				item.WorkflowPhase, item.LinkedPRNumber, item.LastCommandID, item.LastCommandIntent, item.LastActionID,
				item.LastActionKind, item.LastActionTaskName, item.BaseBranch, item.HeadBranch, item.HeadSHA,
				item.BaseSHA, item.Draft, item.MergeableState, item.CIState, item.SkipReason, item.LastReviewID,
				item.LastReviewedHeadSHA, item.LastVerdict, item.RepairState, item.AutomergeState,
				item.StatusCommentID, item.StatusCommentURL, item.LastPublishID, item.LastPublishPhase,
				item.LastPublishReason, item.LastPublishURL, updatedAt, lastSeenAt); err != nil {
				return fmt.Errorf("save monitor item %s/%s %s %s: %w",
					item.MonitorNamespace, item.MonitorName, item.Kind, item.ItemKey, err)
			}
			return nil
		})
}

// GetMonitorItem implements storagev1.RepositoryMonitorStore.
func (s *Store) GetMonitorItem(ctx context.Context, namespace, monitorName, kind, itemKey string) (*storagev1.MonitorItem, error) {
	return readMonitorRecord(ctx, s, "GetMonitorItem", scanMonitorItem, `SELECT `+monitorItemColumns+` FROM monitor_items
		WHERE monitor_namespace = $1 AND monitor_name = $2 AND kind = $3 AND item_key = $4`,
		namespace, monitorName, kind, itemKey)
}

// ListMonitorItems implements storagev1.RepositoryMonitorStore: most
// recently updated first, then by key. Items of different monitors or kinds
// with one key and time follow in monitor and kind order, so pages are
// stable.
func (s *Store) ListMonitorItems(ctx context.Context, filter storagev1.MonitorItemFilter) ([]storagev1.MonitorItem, string, error) {
	q := newMonitorQuery(`SELECT `+monitorItemColumns+` FROM monitor_items`, filter.Namespace)
	monitorFilter(q, "monitor_name", filter.MonitorName)
	monitorFilter(q, "kind", filter.Kind)
	monitorFilter(q, "number", filter.Number)
	monitorFilter(q, "state", filter.State)
	monitorFilter(q, "last_verdict", filter.ReviewVerdict)
	monitorFilter(q, "repair_state", filter.RepairState)
	monitorFilter(q, "automerge_state", filter.AutomergeState)
	return readMonitorPage(ctx, s, "ListMonitorItems", q, "updated_at DESC, item_key, monitor_name, kind",
		filter.Cursor, filter.Limit, scanMonitorItem)
}
