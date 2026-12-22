package pgstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// PostgreSQL error codes the provider acts on.
const (
	codeSerializationFailure = "40001"
	codeDeadlockDetected     = "40P01"
	codeUniqueViolation      = "23505"
	codeUndefinedTable       = "42P01"
	codeInvalidSchemaName    = "3F000"
	codeUntranslatable       = "22P05"
	codeNotInRepertoire      = "22021"
	codeReadOnlyTransaction  = "25006"
	codeProgramLimitExceeded = "54000"
)

// contractErrors are the sentinels a provider reports. An error that matches
// one of them is returned unchanged.
var contractErrors = []error{
	storagev1.ErrNotFound, storagev1.ErrConflict, storagev1.ErrFenced, storagev1.ErrPreconditionFailed,
	storagev1.ErrValidation, storagev1.ErrTooLarge, storagev1.ErrCapacity, storagev1.ErrNotReady,
	storagev1.ErrUnavailable, storagev1.ErrOutcomeUnknown, storagev1.ErrUnauthenticated, storagev1.ErrIncompatible,
	storagev1.ErrDatasetMismatch, storagev1.ErrClockSkew, storagev1.ErrOperationExpired, storagev1.ErrOperationAborted,
	storagev1.ErrDuplicateMismatch, storagev1.ErrTaskDataCleanupChanged, storagev1.ErrTaskJobRevoked,
	storagev1.ErrGatewayOwnedSession, storagev1.ErrSessionConfigurationMismatch, storagev1.ErrUsageSelectionTooLarge,
	storagev1.ErrGatewaySessionCleanupPending, storagev1.ErrGatewayMessageReplayOnly,
	storagev1.ErrTeammateInputTooLarge, storagev1.ErrTeammateCursorExpired,
}

func isContractError(err error) bool {
	for _, sentinel := range contractErrors {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

// retryable reports whether err ended a transaction that committed nothing,
// and running the transaction again may succeed: a serialization failure or
// a deadlock. A unique violation on the operation receipt key means another
// attempt of the same operation committed first; running again replays it.
func retryable(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return false
	}
	switch pgErr.Code {
	case codeSerializationFailure, codeDeadlockDetected:
		return true
	case codeUniqueViolation:
		return pgErr.ConstraintName == "operation_receipts_pkey"
	default:
		return false
	}
}

// classify maps an error from a transaction that committed nothing to the
// contract's errors. A contract error passes through.
func classify(ctx context.Context, err error) error {
	if err == nil || isContractError(err) {
		return err
	}
	if ctx.Err() != nil {
		return fmt.Errorf("%w: %w", storagev1.ErrUnavailable, err)
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch {
		case pgErr.Code == codeUntranslatable || pgErr.Code == codeNotInRepertoire:
			// PostgreSQL text cannot hold U+0000.
			return fmt.Errorf("%w: %w", storagev1.ErrValidation, err)
		case pgErr.Code == codeProgramLimitExceeded:
			// A value too large to store, such as an identifier the
			// contract leaves unbounded that is too large for its index.
			return fmt.Errorf("%w: %w", storagev1.ErrValidation, err)
		case pgErr.Code == codeReadOnlyTransaction:
			// The connection reached a server in recovery, such as a former
			// primary after a failover; a new connection finds the primary.
			return fmt.Errorf("%w: %w", storagev1.ErrUnavailable, err)
		case pgErr.Code == codeUndefinedTable || pgErr.Code == codeInvalidSchemaName:
			return fmt.Errorf("%w: the dataset schema is missing or incomplete: %w", storagev1.ErrIncompatible, err)
		case len(pgErr.Code) == 5 && (pgErr.Code[:2] == "08" || pgErr.Code[:2] == "28" || pgErr.Code[:2] == "53" ||
			pgErr.Code[:2] == "57"):
			// Connection exceptions, a rejected database login, insufficient
			// resources and operator intervention, such as a server shutting
			// down. A rejected login is the adapter's own credential, not the
			// caller's, so it is not ErrUnauthenticated.
			return fmt.Errorf("%w: %w", storagev1.ErrUnavailable, err)
		default:
			return err
		}
	}
	// Anything else failed before COMMIT was sent, such as a lost connection;
	// the server rolls the transaction back.
	return fmt.Errorf("%w: %w", storagev1.ErrUnavailable, err)
}

// commitRefused reports whether err, returned by COMMIT, proves that the
// transaction rolled back: the server reported it with severity ERROR, which
// it does only before writing the commit record. A FATAL or PANIC can follow
// a commit record already made durable, for example when the backend is
// terminated while waiting for a synchronous standby, so it proves nothing.
func commitRefused(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return false
	}
	severity := pgErr.SeverityUnlocalized
	if severity == "" {
		severity = pgErr.Severity
	}
	return severity == "ERROR"
}

// classifyCommit maps an error from COMMIT. A refusal the server reported
// with severity ERROR committed nothing, and neither did a COMMIT the driver
// never sent. Anything else may have committed.
func classifyCommit(ctx context.Context, err error) error {
	if commitRefused(err) {
		return classify(ctx, err)
	}
	if _, ok := errors.AsType[*pgconn.PgError](err); !ok && pgconn.SafeToRetry(err) {
		return classify(ctx, err)
	}
	return fmt.Errorf("%w: the commit may have been made durable but its result was lost: %w",
		storagev1.ErrOutcomeUnknown, err)
}
