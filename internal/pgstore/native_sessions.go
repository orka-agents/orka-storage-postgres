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

// Native session records arrive sealed by Orka. The adapter stores the nonce
// and ciphertext as opaque bytes and decides ownership, transcript
// boundaries and monotonic history from the plain fields beside them. Every
// write that judges a record's transcript boundary holds the Session's row,
// which transcript appends also hold, so the boundary it judged is the one it
// commits against.

const (
	nativeOperationCapture = "capture"
	nativeOperationImport  = "import"
	// nativeImportSessionType is the type of the Session an import creates,
	// as the SQLite engine creates it.
	nativeImportSessionType = "task"
)

const nativeSessionColumns = `namespace, session_name, session_uid, record_digest, data_digest, source_operation_id,
	runtime_generation, message_count, through_message_id, nonce, ciphertext`

func scanSealedNativeSession(row pgx.Row) (*storagev1.SealedNativeSession, error) {
	var record storagev1.SealedNativeSession
	var messageCount int64
	if err := row.Scan(&record.Namespace, &record.SessionName, &record.SessionUID, &record.RecordDigest,
		&record.DataDigest, &record.SourceOperationID, &record.RuntimeSessionGeneration, &messageCount,
		&record.ThroughMessageID, &record.Nonce, &record.Ciphertext); err != nil {
		return nil, err
	}
	record.MessageCount = int(messageCount)
	return &record, nil
}

// readSealedNativeSession returns the Session's stored native record, or
// ErrNotFound.
func readSealedNativeSession(ctx context.Context, tx pgx.Tx, namespace, name string) (*storagev1.SealedNativeSession, error) {
	record, err := scanSealedNativeSession(tx.QueryRow(ctx, `SELECT `+nativeSessionColumns+`
		FROM native_session_snapshots WHERE namespace = $1 AND session_name = $2`, namespace, name))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read the native state of session %s/%s: %w", namespace, name, err)
	}
	return record, nil
}

// writeSealedNativeSession stores record as the Session's native record,
// replacing the stored one.
func writeSealedNativeSession(ctx context.Context, tx pgx.Tx, record storagev1.SealedNativeSession) error {
	if _, err := tx.Exec(ctx, `INSERT INTO native_session_snapshots (`+nativeSessionColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (namespace, session_name) DO UPDATE SET session_uid = EXCLUDED.session_uid,
			record_digest = EXCLUDED.record_digest, data_digest = EXCLUDED.data_digest,
			source_operation_id = EXCLUDED.source_operation_id, runtime_generation = EXCLUDED.runtime_generation,
			message_count = EXCLUDED.message_count, through_message_id = EXCLUDED.through_message_id,
			nonce = EXCLUDED.nonce, ciphertext = EXCLUDED.ciphertext`,
		record.Namespace, record.SessionName, record.SessionUID, record.RecordDigest, record.DataDigest,
		record.SourceOperationID, record.RuntimeSessionGeneration, int64(record.MessageCount), record.ThroughMessageID,
		record.Nonce, record.Ciphertext); err != nil {
		return fmt.Errorf("store the native state of session %s/%s: %w", record.Namespace, record.SessionName, err)
	}
	return nil
}

// nativeSessionBasis is what a native record is judged against: the
// Session's canonical owner and its transcript boundary.
type nativeSessionBasis struct {
	owner        string
	messageCount int
	lastID       string
}

// nativeSessionOwner reads the basis of a Session's native state: its
// canonical owner is the Session UID bound to it for cleanup. With mode
// lockGuards it holds the Session's row until the transaction ends. A
// gateway Session is ErrGatewayOwnedSession; a Session whose cleanup is
// pending, or a name deleted with native state, is ErrConflict.
func nativeSessionOwner(ctx context.Context, tx pgx.Tx, namespace, name string, mode guardMode) (nativeSessionBasis, error) {
	var sessionType, owner string
	var messageCount int64
	query := `SELECT session_type, message_count, control_session_uid FROM sessions WHERE namespace = $1 AND name = $2`
	if mode == lockGuards {
		query += ` FOR NO KEY UPDATE`
	}
	err := tx.QueryRow(ctx, query, namespace, name).Scan(&sessionType, &messageCount, &owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return nativeSessionBasis{}, storagev1.ErrNotFound
	}
	if err != nil {
		return nativeSessionBasis{}, fmt.Errorf("read session %s/%s: %w", namespace, name, err)
	}
	if sessionType == storagev1.SessionTypeGateway {
		return nativeSessionBasis{}, storagev1.ErrGatewayOwnedSession
	}
	pending, err := cleanupIntentExists(ctx, tx, namespace, name)
	if err != nil {
		return nativeSessionBasis{}, err
	}
	if pending {
		return nativeSessionBasis{}, storagev1.ConflictErrorf("session %s/%s is being deleted", namespace, name)
	}
	if err := ensureNativeSessionNameAvailable(ctx, tx, namespace, name); err != nil {
		return nativeSessionBasis{}, err
	}
	lastID, err := lastSessionMessageID(ctx, tx, namespace, name, messageCount)
	if err != nil {
		return nativeSessionBasis{}, err
	}
	return nativeSessionBasis{owner: owner, messageCount: int(messageCount), lastID: lastID}, nil
}

// lastSessionMessageID returns the ID of the Session's last transcript
// message, or empty when count is zero.
func lastSessionMessageID(ctx context.Context, tx pgx.Tx, namespace, name string, count int64) (string, error) {
	if count <= 0 {
		return "", nil
	}
	var lastID string
	err := tx.QueryRow(ctx, `SELECT message_id FROM session_messages WHERE namespace = $1 AND session_name = $2
		ORDER BY sort_order DESC, id DESC LIMIT 1`, namespace, name).Scan(&lastID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read the last message of session %s/%s: %w", namespace, name, err)
	}
	return lastID, nil
}

// ensureNativeSessionNameAvailable refuses a name reserved by a Session
// deleted with native state.
func ensureNativeSessionNameAvailable(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	var deleted bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM native_session_deleted_names
		WHERE namespace = $1 AND session_name = $2)`, namespace, name).Scan(&deleted); err != nil {
		return fmt.Errorf("read the deleted native session names: %w", err)
	}
	if deleted {
		return storagev1.ConflictErrorf("deleted native Session name %s/%s is reserved", namespace, name)
	}
	return nil
}

// hasNativeSession reports whether the Session has a native record.
func hasNativeSession(ctx context.Context, tx pgx.Tx, namespace, name string) (bool, error) {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM native_session_snapshots
		WHERE namespace = $1 AND session_name = $2)`, namespace, name).Scan(&exists); err != nil {
		return false, fmt.Errorf("read the native state of session %s/%s: %w", namespace, name, err)
	}
	return exists, nil
}

// rejectLegacyNativeSession refuses a Task lock or a transcript write on a
// Session with native state: its checkpoint boundary moves only through
// native continuity.
func rejectLegacyNativeSession(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	native, err := hasNativeSession(ctx, tx, namespace, name)
	if err != nil {
		return err
	}
	if native {
		return storagev1.ValidationErrorf("native Session %s/%s requires a runtime with native continuity; "+
			"legacy locks and transcript writes are unsupported", namespace, name)
	}
	return nil
}

// deleteNativeSession removes a Session's native state with the Session,
// and reserves its name when it had a native record.
func deleteNativeSession(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	if _, err := tx.Exec(ctx, `INSERT INTO native_session_deleted_names (namespace, session_name)
		SELECT namespace, session_name FROM native_session_snapshots WHERE namespace = $1 AND session_name = $2
		ON CONFLICT DO NOTHING`, namespace, name); err != nil {
		return fmt.Errorf("reserve the native session name %s/%s: %w", namespace, name, err)
	}
	for _, table := range []string{"native_session_snapshots", "native_session_operations", "native_session_finalizations"} {
		if _, err := tx.Exec(ctx, `DELETE FROM `+table+` WHERE namespace = $1 AND session_name = $2`,
			namespace, name); err != nil {
			return fmt.Errorf("delete the native state of session %s/%s: %w", namespace, name, err)
		}
	}
	return nil
}

// GetSealedNativeSession implements storagev1.SealedNativeSessionStore. It
// returns the record only to its canonical owner and only while it covers the
// Session's current transcript.
func (s *Store) GetSealedNativeSession(
	ctx context.Context, namespace, name, uid string,
) (*storagev1.SealedNativeSession, error) {
	var record *storagev1.SealedNativeSession
	err := s.read(ctx, "GetSealedNativeSession", func(ctx context.Context, tx pgx.Tx) error {
		stored, err := readSealedNativeSession(ctx, tx, namespace, name)
		if err != nil {
			return err
		}
		basis, err := nativeSessionOwner(ctx, tx, namespace, name, readGuards)
		if err != nil {
			return err
		}
		if basis.owner != uid || (stored.SessionUID != "" && stored.SessionUID != uid) {
			return storagev1.ConflictErrorf("native state of session %s/%s belongs to another owner", namespace, name)
		}
		if stored.MessageCount != basis.messageCount || stored.ThroughMessageID != basis.lastID {
			return storagev1.ConflictErrorf("native state of session %s/%s does not cover the current transcript",
				namespace, name)
		}
		record = stored
		return nil
	})
	if err != nil {
		return nil, err
	}
	return record, nil
}

// SaveSealedNativeSession implements storagev1.SealedNativeSessionStore. A
// capture must cover the current transcript and advance the stored record's
// runtime generation or transcript boundary; a repeated capture operation is
// judged by its request digest.
func (s *Store) SaveSealedNativeSession(ctx context.Context, request storagev1.SaveSealedNativeSessionRequest) error {
	_, err := writeOperation(ctx, s, "SaveSealedNativeSession", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			return noResult{}, saveSealedNativeSession(ctx, tx, request)
		})
	return err
}

func saveSealedNativeSession(ctx context.Context, tx pgx.Tx, request storagev1.SaveSealedNativeSessionRequest) error {
	record := request.Record
	if err := record.Validate(); err != nil {
		return err
	}
	if record.SessionUID == "" {
		return storagev1.ValidationErrorf("native capture requires the canonical Session UID")
	}
	if err := storagev1.ValidateCanonicalDigest("native capture request digest", request.RequestDigest); err != nil {
		return err
	}
	basis, err := nativeSessionOwner(ctx, tx, record.Namespace, record.SessionName, lockGuards)
	if err != nil {
		return err
	}
	if basis.owner != record.SessionUID {
		return storagev1.ConflictErrorf("native capture of session %s/%s is not from its canonical owner",
			record.Namespace, record.SessionName)
	}
	var priorDigest string
	err = tx.QueryRow(ctx, `SELECT request_digest FROM native_session_operations
		WHERE namespace = $1 AND session_name = $2 AND kind = $3
			AND operation_key = sha256(convert_to($4, 'UTF8')) AND operation_id = $4`,
		record.Namespace, record.SessionName, nativeOperationCapture, record.SourceOperationID).Scan(&priorDigest)
	if err == nil {
		if priorDigest == request.RequestDigest {
			return nil
		}
		return fmt.Errorf("%w: native capture %q was recorded for another request",
			storagev1.ErrDuplicateMismatch, record.SourceOperationID)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read native capture %q: %w", record.SourceOperationID, err)
	}
	if basis.messageCount != record.MessageCount || basis.lastID != record.ThroughMessageID {
		return storagev1.ConflictErrorf("native capture of session %s/%s does not cover the current transcript",
			record.Namespace, record.SessionName)
	}
	prior, err := readSealedNativeSession(ctx, tx, record.Namespace, record.SessionName)
	switch {
	case err == nil:
		if (prior.SessionUID != "" && prior.SessionUID != record.SessionUID) ||
			record.RuntimeSessionGeneration < prior.RuntimeSessionGeneration || record.MessageCount < prior.MessageCount ||
			(record.RuntimeSessionGeneration == prior.RuntimeSessionGeneration && record.MessageCount == prior.MessageCount) {
			return storagev1.ConflictErrorf("native capture of session %s/%s does not advance the stored checkpoint",
				record.Namespace, record.SessionName)
		}
	case !errors.Is(err, storagev1.ErrNotFound):
		return err
	}
	if err := writeSealedNativeSession(ctx, tx, record); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO native_session_operations
			(namespace, session_name, kind, operation_key, operation_id, request_digest, receipt)
		VALUES ($1, $2, $3, sha256(convert_to($4, 'UTF8')), $4, $5, $6)`, record.Namespace, record.SessionName,
		nativeOperationCapture, record.SourceOperationID, request.RequestDigest, []byte("{}")); err != nil {
		return fmt.Errorf("record native capture %q: %w", record.SourceOperationID, err)
	}
	return nil
}

// StageSealedNativeSessionImport implements
// storagev1.SealedNativeSessionStore. It creates the Session and stores the
// staged record with its receipt in one transaction; it never replaces a
// Session that exists, even an empty one.
func (s *Store) StageSealedNativeSessionImport(
	ctx context.Context, request storagev1.StageSealedNativeSessionImportRequest,
) (*storagev1.NativeSessionImportReceipt, error) {
	return writeOperation(ctx, s, "StageSealedNativeSessionImport", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (*storagev1.NativeSessionImportReceipt, error) {
			record, receipt := request.Record, request.Receipt
			if err := validateNativeImport(record, receipt); err != nil {
				return nil, err
			}
			receipt.CreatedAt = receipt.CreatedAt.UTC()
			if err := ensureNativeImportNameFree(ctx, tx, record.Namespace, record.SessionName); err != nil {
				return nil, err
			}
			var sessionType string
			err := tx.QueryRow(ctx, `SELECT session_type FROM sessions WHERE namespace = $1 AND name = $2 FOR NO KEY UPDATE`,
				record.Namespace, record.SessionName).Scan(&sessionType)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("read session %s/%s: %w", record.Namespace, record.SessionName, err)
			}
			if sessionType == storagev1.SessionTypeGateway {
				return nil, storagev1.ErrGatewayOwnedSession
			}
			var digest string
			var encoded []byte
			err = tx.QueryRow(ctx, `SELECT request_digest, receipt FROM native_session_operations
				WHERE namespace = $1 AND session_name = $2 AND kind = $3
					AND operation_key = sha256(convert_to($4, 'UTF8')) AND operation_id = $4`,
				record.Namespace, record.SessionName, nativeOperationImport, record.SourceOperationID).Scan(&digest, &encoded)
			if err == nil {
				if digest != receipt.RequestDigest {
					return nil, fmt.Errorf("%w: native import %q was recorded for another request",
						storagev1.ErrDuplicateMismatch, record.SourceOperationID)
				}
				var stored storagev1.NativeSessionImportReceipt
				if err := json.Unmarshal(encoded, &stored); err != nil {
					return nil, fmt.Errorf("decode native import receipt %q: %w", record.SourceOperationID, err)
				}
				stored.CreatedAt = stored.CreatedAt.UTC()
				return &stored, nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("read native import %q: %w", record.SourceOperationID, err)
			}
			createdAt, err := encodeTime(receipt.CreatedAt)
			if err != nil {
				return nil, err
			}
			created, err := tx.Exec(ctx, `INSERT INTO sessions (namespace, name, session_type, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $4) ON CONFLICT (namespace, name) DO NOTHING`,
				record.Namespace, record.SessionName, nativeImportSessionType, createdAt)
			if err != nil {
				return nil, fmt.Errorf("create session %s/%s: %w", record.Namespace, record.SessionName, err)
			}
			if created.RowsAffected() != 1 {
				return nil, storagev1.ConflictErrorf("session %s/%s exists", record.Namespace, record.SessionName)
			}
			if err := writeSealedNativeSession(ctx, tx, record); err != nil {
				return nil, err
			}
			encoded, err = json.Marshal(receipt)
			if err != nil {
				return nil, fmt.Errorf("encode native import receipt %q: %w", record.SourceOperationID, err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO native_session_operations
					(namespace, session_name, kind, operation_key, operation_id, request_digest, receipt)
				VALUES ($1, $2, $3, sha256(convert_to($4, 'UTF8')), $4, $5, $6)`, record.Namespace, record.SessionName,
				nativeOperationImport, record.SourceOperationID, receipt.RequestDigest, encoded); err != nil {
				return nil, fmt.Errorf("record native import %q: %w", record.SourceOperationID, err)
			}
			return &receipt, nil
		})
}

// ensureNativeImportNameFree refuses an import of a name with a pending or
// completed cleanup, whatever the completion, or a name deleted with native
// state.
func ensureNativeImportNameFree(ctx context.Context, tx pgx.Tx, namespace, name string) error {
	var denied bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_cleanup_intents WHERE namespace = $1 AND session_name = $2)
			OR EXISTS (SELECT 1 FROM session_cleanup_completions WHERE namespace = $1 AND session_name = $2)`,
		namespace, name).Scan(&denied); err != nil {
		return fmt.Errorf("read the cleanup of session %s/%s: %w", namespace, name, err)
	}
	if denied {
		return storagev1.ConflictErrorf("session %s/%s is being deleted or was deleted", namespace, name)
	}
	return ensureNativeSessionNameAvailable(ctx, tx, namespace, name)
}

func validateNativeImport(record storagev1.SealedNativeSession, receipt storagev1.NativeSessionImportReceipt) error {
	if err := record.Validate(); err != nil {
		return err
	}
	if record.SessionUID != "" || record.MessageCount != 0 {
		return storagev1.ValidationErrorf("staged native import must not carry runtime ownership")
	}
	if receipt.Namespace != record.Namespace || receipt.SessionName != record.SessionName ||
		receipt.OperationID != record.SourceOperationID || receipt.DataDigest != record.DataDigest {
		return storagev1.ValidationErrorf("native import receipt does not match the staged record")
	}
	if err := storagev1.ValidateCanonicalDigest("native import request digest", receipt.RequestDigest); err != nil {
		return err
	}
	if receipt.CreatedAt.IsZero() {
		return storagev1.ValidationErrorf("native import creation time is required")
	}
	return nil
}

// ListSealedNativeSessions implements storagev1.SealedNativeSessionStore: by
// namespace and Session name, paged as ListSealedAgentExecutionSnapshots.
func (s *Store) ListSealedNativeSessions(ctx context.Context, cursor string, limit int) (*storagev1.SealedNativeSessionPage, error) {
	if err := validateSealedPageLimit(limit); err != nil {
		return nil, err
	}
	afterNamespace, afterName, err := decodeKeysetCursor(cursor)
	if err != nil {
		return nil, err
	}
	var page *storagev1.SealedNativeSessionPage
	err = s.read(ctx, "ListSealedNativeSessions", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+nativeSessionColumns+` FROM native_session_snapshots
			WHERE (namespace, session_name) > ($1, $2) ORDER BY namespace, session_name LIMIT $3`,
			afterNamespace, afterName, limit)
		if err != nil {
			return fmt.Errorf("list sealed native sessions: %w", err)
		}
		records, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (storagev1.SealedNativeSession, error) {
			record, err := scanSealedNativeSession(row)
			if err != nil {
				return storagev1.SealedNativeSession{}, err
			}
			return *record, nil
		})
		if err != nil {
			return fmt.Errorf("list sealed native sessions: %w", err)
		}
		read := &storagev1.SealedNativeSessionPage{Sessions: records}
		if read.Sessions == nil {
			read.Sessions = make([]storagev1.SealedNativeSession, 0)
		}
		if len(records) == limit {
			last := records[limit-1]
			var more bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM native_session_snapshots
				WHERE (namespace, session_name) > ($1, $2))`, last.Namespace, last.SessionName).Scan(&more); err != nil {
				return fmt.Errorf("list sealed native sessions: %w", err)
			}
			if more {
				read.NextCursor = encodeKeysetCursor(last.Namespace, last.SessionName)
			}
		}
		page = read
		return nil
	})
	if err != nil {
		return nil, err
	}
	return page, nil
}

// commitSealedNativeFinalization binds sealed native state to the messages
// a turn finalization appended in this transaction: the record must cover
// exactly that transcript boundary. It records the native digest the turn
// bound. The caller holds the Session's row.
func commitSealedNativeFinalization(
	ctx context.Context, tx pgx.Tx, turnID string, request storagev1.SealedSessionTurnFinalization,
) error {
	native := request.NativeSession
	if native == nil {
		return nil
	}
	namespace, name, uid := request.Namespace, request.SessionName, request.Key.SessionUID
	record := native.Record
	if record.Namespace != namespace || record.SessionName != name {
		return storagev1.ConflictErrorf("native capture does not match finalized Session ownership")
	}
	basis, err := nativeSessionOwner(ctx, tx, namespace, name, lockGuards)
	if err != nil {
		return err
	}
	if basis.owner != uid {
		return storagev1.ConflictErrorf("native state of session %s/%s belongs to another owner", namespace, name)
	}
	if record.MessageCount != basis.messageCount || record.ThroughMessageID != basis.lastID {
		return storagev1.ConflictErrorf("native session state does not cover the finalized transcript")
	}
	if native.Carried {
		err = carrySealedNativeSession(ctx, tx, uid, native)
	} else {
		if record.SessionUID != uid {
			return storagev1.ConflictErrorf("native capture does not match finalized Session ownership")
		}
		err = saveSealedNativeSession(ctx, tx, storagev1.SaveSealedNativeSessionRequest{Record: record, RequestDigest: native.RequestDigest})
	}
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO native_session_finalizations (turn_id, namespace, session_name, capture_digest)
		VALUES ($1, $2, $3, $4)`, turnID, namespace, name, request.NativeSessionDigest); err != nil {
		return fmt.Errorf("record the native state of session turn %q: %w", turnID, err)
	}
	return nil
}

// carrySealedNativeSession replaces the stored checkpoint with the same
// checkpoint at an advanced transcript boundary. The stored record must be
// the one Orka opened, and its plain facts must carry over unchanged.
func carrySealedNativeSession(ctx context.Context, tx pgx.Tx, uid string, native *storagev1.SealedNativeSessionFinalization) error {
	record := native.Record
	if err := record.Validate(); err != nil {
		return err
	}
	prior, err := readSealedNativeSession(ctx, tx, record.Namespace, record.SessionName)
	if err != nil {
		return err
	}
	if prior.RecordDigest != native.ExpectedRecordDigest || (prior.SessionUID != "" && prior.SessionUID != uid) ||
		prior.SessionUID != record.SessionUID || prior.DataDigest != record.DataDigest ||
		prior.SourceOperationID != record.SourceOperationID || prior.RuntimeSessionGeneration != record.RuntimeSessionGeneration {
		return storagev1.ConflictErrorf("carried native checkpoint does not match the stored checkpoint")
	}
	if record.MessageCount < prior.MessageCount {
		return storagev1.ConflictErrorf("carried native checkpoint moves the transcript boundary back")
	}
	return writeSealedNativeSession(ctx, tx, record)
}
