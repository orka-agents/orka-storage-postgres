package pgstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// A Session's cleanup judges its SessionTurns: every turn must be finalized
// under the cleanup's Session UID and its terminal projection settled.
// Completion archives each turn's finalization evidence with its settled
// projection as a turn cleanup receipt, then deletes the projections with
// the turns.

// checkCleanupTurns refuses a cleanup of a Session with a turn that is open,
// belongs to another Session UID or carries a malformed outcome marker, and
// a transcript-only cleanup of a Session with any turn. It returns how many
// turns the Session has.
func checkCleanupTurns(ctx context.Context, tx pgx.Tx, intent storagev1.SessionCleanupIntent) (int, error) {
	rows, err := tx.Query(ctx, `SELECT session_uid, state, terminal_kind, terminal_content
		FROM session_turns WHERE namespace = $1 AND session_name = $2`, intent.Namespace, intent.SessionName)
	if err != nil {
		return 0, fmt.Errorf("read the turns of session %s/%s: %w", intent.Namespace, intent.SessionName, err)
	}
	count := 0
	var sessionUID, state, terminalKind, terminalContent string
	_, err = pgx.ForEachRow(rows, []any{&sessionUID, &state, &terminalKind, &terminalContent}, func() error {
		count++
		if intent.SessionUID == "" || sessionUID != intent.SessionUID || state != string(storagev1.SessionTurnFinalized) {
			return storagev1.ConflictErrorf("session %s/%s has a turn that is open or not under Kubernetes Session UID %q",
				intent.Namespace, intent.SessionName, intent.SessionUID)
		}
		if terminalKind == string(storagev1.SessionTurnOutcomeMarker) {
			var marker struct {
				Kind string `json:"kind"`
			}
			if err := json.Unmarshal([]byte(terminalContent), &marker); err != nil {
				return storagev1.ConflictErrorf("session %s/%s has a turn with a malformed outcome marker",
					intent.Namespace, intent.SessionName)
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

// requireSettledTurnProjections refuses to delete the Session's turns while
// an outbox projection of one is neither delivered nor dead-lettered, or
// while a finalized turn's recorded terminal projection is missing or is
// another projection under its ID: a turn finalized before this adapter
// stored outbox projections has none, and a cleanup could not archive it.
// Repeating that turn's finalization restores the projection.
func requireSettledTurnProjections(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	var unsettled, missing bool
	if err := tx.QueryRow(ctx, `SELECT
			EXISTS (SELECT 1 FROM outbox_projections AS projection
				JOIN session_turns AS turn ON projection.aggregate_kind = $3 AND projection.aggregate_id = turn.id
				WHERE turn.namespace = $1 AND turn.session_name = $2 AND projection.state NOT IN ($4, $5)),
			EXISTS (SELECT 1 FROM session_turns AS turn
				WHERE turn.namespace = $1 AND turn.session_name = $2 AND turn.state = $6
					AND NOT EXISTS (SELECT 1 FROM outbox_projections AS projection
						WHERE projection.id = turn.projection_id AND projection.aggregate_kind = $3
							AND projection.aggregate_id = turn.id AND projection.projection_kind = turn.projection_kind
							AND projection.payload_digest = turn.projection_digest))`,
		namespace, name, sessionTurnAggregateKind, string(storagev1.OutboxProjectionDelivered),
		string(storagev1.OutboxProjectionDeadLetter), string(storagev1.SessionTurnFinalized)).
		Scan(&unsettled, &missing); err != nil {
		return fmt.Errorf("read the turn projections of session %s/%s: %w", namespace, name, err)
	}
	if unsettled {
		return storagev1.ConflictErrorf("session %s/%s has turns whose terminal projections have not settled",
			namespace, name)
	}
	if missing {
		return storagev1.ConflictErrorf("session %s/%s has a finalized turn without its terminal projection; "+
			"repeating the turn's finalization restores it", namespace, name)
	}
	return nil
}

// deleteTurnProjections deletes the outbox projections of the Session's
// turns, before the turns themselves.
func deleteTurnProjections(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	if _, err := tx.Exec(ctx, `DELETE FROM outbox_projections
		WHERE aggregate_kind = $3
			AND aggregate_id IN (SELECT id FROM session_turns WHERE namespace = $1 AND session_name = $2)`,
		namespace, name, sessionTurnAggregateKind); err != nil {
		return fmt.Errorf("delete the turn projections of session %s/%s: %w", namespace, name, err)
	}
	return nil
}

// archiveCleanupTurns records, for each of the Session's turns, a turn
// cleanup receipt: its finalization evidence with its terminal projection
// as it settled.
func archiveCleanupTurns(ctx context.Context, tx pgx.Tx, intent storagev1.SessionCleanupIntent) error {
	return eachTurnCleanupReceipt(ctx, tx, intent, func(turn storagev1.SessionTurn, receipt storagev1.SessionTurnCleanupReceipt) error {
		encoded, err := json.Marshal(receipt)
		if err != nil {
			return fmt.Errorf("encode the cleanup receipt of Session turn %q: %w", turn.ID, err)
		}
		inserted, err := tx.Exec(ctx, `INSERT INTO session_turn_cleanup_receipts (turn_id, prompt_attempt_id, namespace,
				session_name, session_uid, receipt_digest, receipt)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT DO NOTHING`,
			turn.ID, turn.PromptAttemptID, intent.Namespace, intent.SessionName, intent.SessionUID,
			storagev1.CanonicalBytesDigest(encoded), encoded)
		if err != nil {
			return fmt.Errorf("archive Session turn cleanup receipt: %w", err)
		}
		if inserted.RowsAffected() != 1 {
			return storagev1.ConflictErrorf("Session turn %q or its prompt attempt already has a cleanup receipt", turn.ID)
		}
		return nil
	})
}

// requireArchivableTurns refuses a cleanup whose completion could not
// archive one of the Session's turns: one whose receipt would not validate,
// such as a turn whose terminal projection is not the canonical
// TaskTerminalStatus projection, or whose turn or prompt attempt already has
// a receipt. A preparation that passes it records a plan that can complete.
func requireArchivableTurns(ctx context.Context, tx pgx.Tx, intent storagev1.SessionCleanupIntent) error {
	return eachTurnCleanupReceipt(ctx, tx, intent, func(turn storagev1.SessionTurn, _ storagev1.SessionTurnCleanupReceipt) error {
		var archived bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_turn_cleanup_receipts
				WHERE turn_id = $1 OR prompt_attempt_id = $2)`, turn.ID, turn.PromptAttemptID).Scan(&archived); err != nil {
			return fmt.Errorf("read the cleanup receipts of Session turn %q: %w", turn.ID, err)
		}
		if archived {
			return storagev1.ConflictErrorf("Session turn %q or its prompt attempt already has a cleanup receipt", turn.ID)
		}
		return nil
	})
}

// eachTurnCleanupReceipt builds, one at a time, the cleanup receipt of each
// of the Session's turns, validated, and passes it to fn.
func eachTurnCleanupReceipt(
	ctx context.Context, tx pgx.Tx, intent storagev1.SessionCleanupIntent,
	fn func(storagev1.SessionTurn, storagev1.SessionTurnCleanupReceipt) error,
) error {
	turns, err := listCleanupTurns(ctx, tx, intent)
	if err != nil {
		return err
	}
	for _, turn := range turns {
		projection, err := readOutboxProjection(ctx, tx, turn.ProjectionID, false)
		if err != nil {
			return fmt.Errorf("archive Session turn %q terminal projection: %w", turn.ID, err)
		}
		if turn.ProjectionKind != projection.ProjectionKind {
			return storagev1.ConflictErrorf("Session turn %q does not match its terminal projection kind", turn.ID)
		}
		receipt := storagev1.SessionTurnCleanupReceipt{
			Namespace: intent.Namespace, SessionName: intent.SessionName,
			OperationID: intent.OperationID, OperationDigest: intent.OperationDigest,
			TurnID: turn.ID, Key: turn.Key, PromptAttemptID: turn.PromptAttemptID,
			TerminalKind: turn.TerminalKind, FinalizedAt: *turn.FinalizedAt,
			PublicationID: turn.PublicationID, PublicationReceipt: turn.PublicationReceipt,
			ProjectionID: turn.ProjectionID, ProjectionKind: turn.ProjectionKind, ProjectionDigest: turn.ProjectionDigest,
			AggregateKind: projection.AggregateKind, AggregateID: projection.AggregateID,
			Payload: []byte(projection.Payload), PayloadDigest: projection.PayloadDigest,
			ProjectionState: projection.State, DeliveryDigest: projection.DeliveryDigest, DeliveredAt: projection.DeliveredAt,
		}
		if err := receipt.Validate(intent.Namespace, intent.SessionName, turn.ID); err != nil {
			return fmt.Errorf("session turn %q cannot be archived: %w", turn.ID, err)
		}
		if err := fn(turn, receipt); err != nil {
			return err
		}
	}
	return nil
}

// listCleanupTurns returns the Session's turns, finalized under the
// cleanup's Session UID, without their user prompts or terminal content.
func listCleanupTurns(ctx context.Context, tx pgx.Tx, intent storagev1.SessionCleanupIntent) ([]storagev1.SessionTurn, error) {
	rows, err := tx.Query(ctx, `SELECT id FROM session_turns WHERE namespace = $1 AND session_name = $2 ORDER BY id`,
		intent.Namespace, intent.SessionName)
	if err != nil {
		return nil, fmt.Errorf("list the turns of session %s/%s: %w", intent.Namespace, intent.SessionName, err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list the turns of session %s/%s: %w", intent.Namespace, intent.SessionName, err)
	}
	turns := make([]storagev1.SessionTurn, 0, len(ids))
	for _, id := range ids {
		turn, err := readSessionTurn(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		canonicalID, err := turn.Key.CanonicalID()
		if err != nil || canonicalID != turn.ID || turn.State != storagev1.SessionTurnFinalized ||
			turn.FinalizedAt == nil || turn.FinalizedAt.IsZero() || turn.Key.SessionUID != intent.SessionUID {
			return nil, storagev1.ConflictErrorf("Session turn %q is not finalized under the cleanup identity", id)
		}
		turn.UserPrompt, turn.TerminalContent = "", ""
		turns = append(turns, turn)
	}
	return turns, nil
}
