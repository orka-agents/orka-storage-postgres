package pgstore

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

// idleInTransactionTimeout ends a session that holds a transaction open
// without running anything, so a stuck caller cannot hold locks.
const idleInTransactionTimeout = "60s"

// ConfigureSession sets the session settings every connection of a Store
// needs: the dataset's schema as its search_path, serializable isolation for
// every transaction, also a statement run outside an explicit one, commits
// that wait until they are durable, and an end to sessions left idle inside
// a transaction.
func ConfigureSession(config *pgx.ConnConfig, schema string) error {
	if schema == "" {
		return errors.New("pgstore: a dataset schema is required")
	}
	params := config.RuntimeParams
	params["search_path"] = pgx.Identifier{schema}.Sanitize()
	params["default_transaction_isolation"] = "serializable"
	params["synchronous_commit"] = "on"
	params["idle_in_transaction_session_timeout"] = idleInTransactionTimeout
	return nil
}
