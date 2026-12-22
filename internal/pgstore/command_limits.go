package pgstore

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// The limits on the commands a monitor takes from comments, as the SQLite
// engine sets them.
const (
	commandMaxPendingPerMonitor = 20
	commandMaxPendingPerAuthor  = 5
	commandMaxPerAuthorWindow   = 10
	commandMaxPerTargetWindow   = 20
	commandWindow               = time.Hour
)

const (
	commandSourceComment   = "github_comment"
	commandIntentStop      = "stop"
	commandStatusRecording = "recording"
	commandStatusAccepted  = "accepted"
)

// commandPendingStatuses are the statuses of a command still to be
// processed, and commandCountedStatuses those of a command that was taken.
var (
	commandPendingStatuses = []string{commandStatusRecording, commandStatusAccepted}
	commandCountedStatuses = []string{commandStatusRecording, commandStatusAccepted, "processed", "completed"}
)

// checkCommandCapacity refuses with ErrCapacity a command its transaction
// has inserted when it takes its monitor, author or target past a limit.
// Only a pending command from a comment counts, and never one to stop, so
// another reads nothing. Authors are compared as GitHub logins, without
// ASCII case. Each count has its own condition, so each reads one range of
// the index by status and time.
func checkCommandCapacity(ctx context.Context, tx pgx.Tx, e *storagev1.CommandEvent) error {
	if e.Source != commandSourceComment || e.Intent == commandIntentStop ||
		(e.Status != commandStatusRecording && e.Status != commandStatusAccepted) {
		return nil
	}
	since, err := encodeTime(e.CreatedAt.Add(-commandWindow))
	if err != nil {
		return err
	}
	const counted = `monitor_namespace = $1 AND monitor_name = $2 AND source = $3 AND intent <> $4`
	const byAuthor = `lower(author) = lower($5::text COLLATE "C")`
	var monitorPending, authorPending, authorRecent, targetRecent int64
	if err := tx.QueryRow(ctx, `SELECT pending.monitor, pending.author, recent.author, recent.target FROM
			(SELECT count(*) AS monitor, count(*) FILTER (WHERE `+byAuthor+`) AS author
				FROM command_events WHERE `+counted+` AND status = ANY($6)) AS pending,
			(SELECT count(*) FILTER (WHERE `+byAuthor+`) AS author,
					count(*) FILTER (WHERE kind = $7 AND number = $8) AS target
				FROM command_events WHERE `+counted+` AND status = ANY($9) AND created_at > $10) AS recent`,
		e.MonitorNamespace, e.MonitorName, commandSourceComment, commandIntentStop, e.Author, commandPendingStatuses,
		e.Kind, e.Number, commandCountedStatuses, since).Scan(
		&monitorPending, &authorPending, &authorRecent, &targetRecent); err != nil {
		return fmt.Errorf("count the commands of monitor %s/%s: %w", e.MonitorNamespace, e.MonitorName, err)
	}
	for _, limit := range []struct {
		name      string
		used, max int64
	}{
		{"author pending command", authorPending, commandMaxPendingPerAuthor},
		{"author hourly command", authorRecent, commandMaxPerAuthorWindow},
		{"target hourly command", targetRecent, commandMaxPerTargetWindow},
		{"pending command", monitorPending, commandMaxPendingPerMonitor},
	} {
		if limit.used > limit.max {
			return fmt.Errorf("%w: repository monitor %s limit reached", storagev1.ErrCapacity, limit.name)
		}
	}
	return nil
}
