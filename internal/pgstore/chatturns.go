package pgstore

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// AcquireChatTurn implements storagev1.SessionTurnCommitter: it creates the
// chat Session when it is missing and reserves it for one turn until
// request.ExpiresAt. A live Task lock or reservation refuses it; an expired
// one is reclaimed.
func (s *Store) AcquireChatTurn(ctx context.Context, request storagev1.AcquireChatTurnRequest) (bool, error) {
	return writeOperation(ctx, s, "AcquireChatTurn", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (bool, error) {
			session, turnID := request.Session, request.TurnID
			if session == nil {
				return false, storagev1.ValidationErrorf("session is required")
			}
			if session.Namespace == "" || session.Name == "" || session.SessionType == "" || turnID == "" {
				return false, storagev1.ValidationErrorf("session namespace, name, type, and turn ID are required")
			}
			if err := requireRequestTime("chat turn reservation", request.Now); err != nil {
				return false, err
			}
			now, expiresAt := request.Now.UTC(), request.ExpiresAt.UTC()
			if !expiresAt.After(now) {
				return false, storagev1.ValidationErrorf("chat turn expiration must be after the request time")
			}
			createdAt := session.CreatedAt.UTC()
			if session.CreatedAt.IsZero() {
				createdAt = now
			}
			storedCreatedAt, err := encodeTime(createdAt)
			if err != nil {
				return false, err
			}
			storedNow, err := encodeTime(now)
			if err != nil {
				return false, err
			}
			storedExpiresAt, err := encodeTime(expiresAt)
			if err != nil {
				return false, err
			}
			if err := ensureNativeSessionNameAvailable(ctx, tx, session.Namespace, session.Name); err != nil {
				return false, err
			}
			// A pending cleanup, or a completed one that reserves the name,
			// refuses the turn before it can create the Session again.
			reserved, err := sessionNameReserved(ctx, tx, session.Namespace, session.Name)
			if err != nil {
				return false, err
			}
			if reserved {
				return false, storagev1.ConflictErrorf("chat session %s/%s is being deleted or its Kubernetes identity was deleted",
					session.Namespace, session.Name)
			}
			inserted, err := tx.Exec(ctx, `INSERT INTO sessions (namespace, name, session_type, cancelled, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (namespace, name) DO NOTHING`,
				session.Namespace, session.Name, session.SessionType, session.Cancelled, storedCreatedAt, storedNow)
			if err != nil {
				return false, fmt.Errorf("create chat session %s/%s: %w", session.Namespace, session.Name, err)
			}
			created := inserted.RowsAffected() == 1
			guard, err := lockSession(ctx, tx, session.Namespace, session.Name)
			if err != nil {
				return false, err
			}
			native, err := hasNativeSession(ctx, tx, session.Namespace, session.Name)
			if err != nil {
				return false, err
			}
			if native {
				return false, storagev1.ConflictErrorf("native Session %s/%s must continue through an agent Task",
					session.Namespace, session.Name)
			}
			if guard.sessionType == storagev1.SessionTypeGateway {
				return false, storagev1.ErrGatewayOwnedSession
			}
			if guard.taskLockLive(now) {
				return false, storagev1.ConflictErrorf("chat session %s/%s has an active Task", session.Namespace, session.Name)
			}
			if guard.chatTurnLive(now) {
				return false, storagev1.ConflictErrorf("chat session %s/%s already has an active turn", session.Namespace, session.Name)
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions SET chat_turn_id = $3, chat_turn_expires_at = $4, updated_at = $5,
					active_task = '', active_task_uid = '', active_task_expires_at = NULL
				WHERE namespace = $1 AND name = $2`,
				session.Namespace, session.Name, turnID, storedExpiresAt, storedNow); err != nil {
				return false, fmt.Errorf("reserve chat session %s/%s: %w", session.Namespace, session.Name, err)
			}
			return created, nil
		})
}

// ReleaseChatTurn implements storagev1.SessionTurnCommitter: it clears the
// reservation only while turnID holds it. With deleteEmptyCreatedSession, a
// chat Session the turn left untouched, with no messages, tokens or lock, is
// removed instead, unless a Kubernetes identity is bound to it or its cleanup
// is pending: those stay for the coordinated cleanup.
func (s *Store) ReleaseChatTurn(ctx context.Context, namespace, name, turnID string, deleteEmptyCreatedSession bool) error {
	_, err := writeOperation(ctx, s, "ReleaseChatTurn", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if turnID == "" {
				return noResult{}, nil
			}
			if deleteEmptyCreatedSession {
				deleted, err := tx.Exec(ctx, `DELETE FROM sessions
					WHERE namespace = $1 AND name = $2 AND chat_turn_id = $3 AND session_type = $4 AND active_task = ''
						AND control_session_uid = ''
						AND message_count = 0 AND input_tokens = 0 AND output_tokens = 0
						AND NOT EXISTS (SELECT 1 FROM session_messages WHERE namespace = $1 AND session_name = $2)
						AND NOT EXISTS (SELECT 1 FROM session_turns WHERE namespace = $1 AND session_name = $2)
						AND NOT EXISTS (SELECT 1 FROM session_cleanup_intents WHERE namespace = $1 AND session_name = $2)`,
					namespace, name, turnID, storagev1.SessionTypeChat)
				if err != nil {
					return noResult{}, fmt.Errorf("remove empty chat session %s/%s: %w", namespace, name, err)
				}
				if deleted.RowsAffected() == 1 {
					// Removing a Session deletes Task data, so it advances
					// the namespace's cleanup generation, as DeleteSession
					// does.
					return noResult{}, advanceTaskDataCleanup(ctx, tx, namespace)
				}
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions SET chat_turn_id = '', chat_turn_expires_at = NULL
				WHERE namespace = $1 AND name = $2 AND chat_turn_id = $3`, namespace, name, turnID); err != nil {
				return noResult{}, fmt.Errorf("release chat session %s/%s: %w", namespace, name, err)
			}
			return noResult{}, nil
		})
	return err
}

// CommitSessionTurn implements storagev1.SessionTurnCommitter: it appends one
// chat turn's messages and adds its token usage while the turn's
// reservation is live at request.Now and the transcript still has the
// message count the turn observed.
func (s *Store) CommitSessionTurn(ctx context.Context, request storagev1.CommitSessionTurnRequest) error {
	_, err := writeOperation(ctx, s, "CommitSessionTurn", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (noResult, error) {
			if err := validateSessionTurnCommit(request); err != nil {
				return noResult{}, err
			}
			session, now := request.Session, request.Now.UTC()
			if pending, err := cleanupIntentExists(ctx, tx, session.Namespace, session.Name); err != nil {
				return noResult{}, err
			} else if pending {
				return noResult{}, storagev1.ConflictErrorf("session %s/%s is being deleted", session.Namespace, session.Name)
			}
			guard, err := lockSession(ctx, tx, session.Namespace, session.Name)
			if err != nil {
				return noResult{}, err
			}
			switch {
			case guard.sessionType == storagev1.SessionTypeGateway:
				return noResult{}, storagev1.ErrGatewayOwnedSession
			case guard.activeTask != "":
				return noResult{}, storagev1.ConflictErrorf("chat session has an active Task")
			case guard.chatTurnID != request.TurnID:
				return noResult{}, storagev1.ConflictErrorf("chat turn no longer owns session")
			case !guard.chatTurnLive(now):
				return noResult{}, storagev1.ConflictErrorf("chat turn reservation expired")
			case guard.messageCount != int64(request.ExpectedMessageCount):
				return noResult{}, storagev1.ConflictErrorf("session message count is %d, expected %d",
					guard.messageCount, request.ExpectedMessageCount)
			}
			// A native capture can bind the Session after the turn was
			// reserved. Its checkpoint moves only through native continuity,
			// and the turn's messages would leave it behind the transcript.
			if native, err := hasNativeSession(ctx, tx, session.Namespace, session.Name); err != nil {
				return noResult{}, err
			} else if native {
				return noResult{}, storagev1.ConflictErrorf("native Session %s/%s must continue through an agent Task",
					session.Namespace, session.Name)
			}
			inserted, err := insertSessionMessages(ctx, tx, session.Namespace, session.Name, request.Messages, dbNow)
			if err != nil {
				return noResult{}, err
			}
			if inserted != len(request.Messages) {
				return noResult{}, storagev1.ConflictErrorf("chat turn messages were already present")
			}
			updatedAt, err := encodeTime(now)
			if err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `UPDATE sessions
				SET message_count = message_count + $3, input_tokens = input_tokens + $4, output_tokens = output_tokens + $5,
					updated_at = $6
				WHERE namespace = $1 AND name = $2`,
				session.Namespace, session.Name, inserted, request.InputTokens, request.OutputTokens, updatedAt); err != nil {
				return noResult{}, fmt.Errorf("commit a turn of session %s/%s: %w", session.Namespace, session.Name, err)
			}
			return noResult{}, nil
		})
	return err
}

func validateSessionTurnCommit(request storagev1.CommitSessionTurnRequest) error {
	session := request.Session
	switch {
	case session == nil:
		return storagev1.ValidationErrorf("session is required")
	case session.Namespace == "" || session.Name == "" || request.TurnID == "":
		return storagev1.ValidationErrorf("session namespace, name, and turn ID are required")
	case request.ExpectedMessageCount < 0:
		return storagev1.ValidationErrorf("expected message count must not be negative")
	case request.InputTokens < 0 || request.OutputTokens < 0:
		return storagev1.ValidationErrorf("token increments must not be negative")
	case len(request.Messages) == 0 && (request.InputTokens != 0 || request.OutputTokens != 0):
		return storagev1.ValidationErrorf("token increments require transcript messages")
	}
	return requireRequestTime("chat turn commit", request.Now)
}
