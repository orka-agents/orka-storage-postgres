package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// sessionSoulHistorySQL is the transcript of the Session $1/$2 as identity
// reads it: with $3, for a Gateway Session, it leaves out each canonical
// Gateway error attested as unbound and the ingress message it answers.
// Metadata values are strings, so ->> reads them as the SQLite engine's
// json_extract does.
const sessionSoulHistorySQL = `WITH history AS (
	SELECT id, message_id, sort_order, role, source_type, source_ref, metadata_json::jsonb AS metadata
	FROM session_messages WHERE namespace = $1 AND session_name = $2
), unbound_turns AS (
	SELECT failure.id AS error_id, ingress.id AS user_id
	FROM history AS failure JOIN history AS ingress
		ON ingress.role = 'user' AND ingress.source_type = 'gateway-event'
		AND ingress.source_ref = (failure.metadata ->> 'eventId') COLLATE "C"
		AND ingress.message_id = 'gateway:' || ingress.source_ref || ':user'
		AND ingress.sort_order + 1 = failure.sort_order
	WHERE $3::boolean AND failure.role = 'assistant' AND failure.source_type = 'gateway-task'
		AND failure.metadata ->> 'orka.ai/soul-unbound' = 'true'
		AND NOT jsonb_exists(failure.metadata, 'orka.ai/soul-configuration-digest')
		AND failure.metadata ->> 'eventId' <> ''
		AND failure.message_id = ('gateway:' || (failure.metadata ->> 'eventId') || ':error') COLLATE "C"
		AND failure.source_ref <> '' AND failure.source_ref = (failure.metadata ->> 'taskName') COLLATE "C"
), soul_history AS (
	SELECT * FROM history AS message WHERE NOT EXISTS (
		SELECT 1 FROM unbound_turns WHERE message.id = error_id OR message.id = user_id)
) `

// ReadSessionSoul implements storagev1.SessionSoulReader: the identity
// revision pinned for the Session, for the Task that holds its lock. A
// Gateway Session's revision is its first assistant result not attested as
// unbound, or its anchor.
func (s *Store) ReadSessionSoul(ctx context.Context, namespace, name, taskName, taskUID string) (storagev1.SessionSoulState, error) {
	var state storagev1.SessionSoulState
	err := s.read(ctx, "ReadSessionSoul", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		state = storagev1.SessionSoulState{}
		var ownerName, ownerUID string
		err := tx.QueryRow(ctx, `SELECT session_type, active_task, active_task_uid, message_count
			FROM sessions WHERE namespace = $1 AND name = $2`, namespace, name).
			Scan(&state.SessionType, &ownerName, &ownerUID, &state.MessageCount)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read session %s/%s: %w", namespace, name, err)
		}
		if taskUID == "" || ownerName != taskName || ownerUID != taskUID {
			return storagev1.ConflictErrorf("Task no longer owns the Session prompt context")
		}
		gateway := state.SessionType == storagev1.SessionTypeGateway
		var digest *string
		err = tx.QueryRow(ctx, sessionSoulHistorySQL+`, revision AS (
				SELECT metadata ->> 'orka.ai/soul-configuration-digest' AS digest
				FROM soul_history WHERE (NOT $3::boolean OR role = 'assistant' OR source_type = $4)
				ORDER BY sort_order, id LIMIT 1
			) SELECT EXISTS (SELECT 1 FROM revision), (SELECT digest FROM revision),
				COALESCE((SELECT message_id FROM soul_history WHERE source_type <> $4 ORDER BY sort_order, id LIMIT 1), '')`,
			namespace, name, gateway, storagev1.SessionSoulAnchorSource).
			Scan(&state.Established, &digest, &state.FirstMessageID)
		if err != nil {
			return fmt.Errorf("read Session prompt revision: %w", err)
		}
		state.Digest = deref(digest)
		if state.Digest != "" {
			if err := storagev1.ValidateCanonicalDigest("Session soul digest", state.Digest); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return storagev1.SessionSoulState{}, err
	}
	return state, nil
}

// EnsureSessionSoulWithLock implements storagev1.SessionSoulWriter: while
// owner holds the lock of a Session that is not a Gateway's, it pins digest
// as the Session's identity revision with a hidden anchor message before
// every other message. A Session whose first message already pins a
// revision accepts the same digest and refuses another with
// ErrSessionConfigurationMismatch. The anchor changes neither the message
// count nor the transcript readers see.
func (s *Store) EnsureSessionSoulWithLock(ctx context.Context, owner storagev1.SessionOwnerWrite, digest string) error {
	_, err := writeOperation(ctx, s, "EnsureSessionSoulWithLock", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			if err := requireRequestTime("session owner write", owner.Now); err != nil {
				return noResult{}, err
			}
			if digest != "" {
				if err := storagev1.ValidateCanonicalDigest("Session soul digest", digest); err != nil {
					return noResult{}, err
				}
			}
			if owner.OwnerName == "" || owner.OwnerUID == "" {
				return noResult{}, storagev1.ConflictErrorf("Task identity is required to pin Session soul context")
			}
			guard, err := lockSession(ctx, tx, owner.Namespace, owner.Name)
			if err != nil {
				return noResult{}, err
			}
			if guard.sessionType == storagev1.SessionTypeGateway {
				return noResult{}, storagev1.ConflictErrorf("Gateway owns its canonical Session soul context")
			}
			if err := verifySessionOwner(guard, owner); err != nil {
				return noResult{}, err
			}
			var existing *string
			err = tx.QueryRow(ctx, `SELECT metadata_json::jsonb ->> 'orka.ai/soul-configuration-digest'
				FROM session_messages WHERE namespace = $1 AND session_name = $2 ORDER BY sort_order, id LIMIT 1`,
				owner.Namespace, owner.Name).Scan(&existing)
			if err == nil {
				if stored := deref(existing); stored != digest {
					return noResult{}, fmt.Errorf("%w: session %s/%s pins another soul revision",
						storagev1.ErrSessionConfigurationMismatch, owner.Namespace, owner.Name)
				}
				return noResult{}, nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return noResult{}, fmt.Errorf("read the first message of session %s/%s: %w", owner.Namespace, owner.Name, err)
			}
			metadata, err := json.Marshal(map[string]string{storagev1.SessionSoulDigestMetadata: digest})
			if err != nil {
				return noResult{}, err
			}
			createdAt, err := encodeTime(now)
			if err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO session_messages
					(namespace, session_name, message_id, sort_order, role, content, source_type, source_ref, metadata_json, created_at)
				VALUES ($1, $2, $3, 0, 'system', '', $4, '', $5, $6)`,
				owner.Namespace, owner.Name, reservedSoulAnchorID, storagev1.SessionSoulAnchorSource, string(metadata),
				createdAt); err != nil {
				return noResult{}, fmt.Errorf("pin the soul of session %s/%s: %w", owner.Namespace, owner.Name, err)
			}
			return noResult{}, nil
		})
	return err
}

// deref returns the string value points to, or "" for nil.
func deref(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
