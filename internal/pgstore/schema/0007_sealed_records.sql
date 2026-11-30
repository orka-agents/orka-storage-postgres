-- Sealed records: execution snapshots and native Session state. Their nonce
-- and ciphertext are opaque bytes sealed by Orka; the adapter stores them
-- exactly and decides every conditional commit from the plain columns beside
-- them.

-- agent_execution_snapshots holds immutable, content-addressed execution
-- snapshots. A key is never replaced.
CREATE TABLE agent_execution_snapshots (
	task_uid text COLLATE "C" NOT NULL,
	digest text COLLATE "C" NOT NULL,
	schema_version integer NOT NULL CHECK (schema_version > 0),
	nonce bytea NOT NULL CHECK (octet_length(nonce) > 0),
	ciphertext bytea NOT NULL CHECK (octet_length(ciphertext) > 0),
	created_at orka_time NOT NULL,
	PRIMARY KEY (task_uid, digest)
);

-- Retention reads snapshots created before a cutoff in creation order.
CREATE INDEX agent_execution_snapshots_created ON agent_execution_snapshots (created_at, task_uid, digest);

-- native_session_snapshots holds a Session's sealed native record. The row
-- is written only while the Session's row is locked, so its transcript
-- boundary (message_count, through_message_id) is judged against the
-- transcript the same writes order. session_uid is empty for an import no
-- Session has bound yet.
CREATE TABLE native_session_snapshots (
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	session_uid text COLLATE "C" NOT NULL,
	record_digest text COLLATE "C" NOT NULL,
	data_digest text COLLATE "C" NOT NULL,
	source_operation_id text COLLATE "C" NOT NULL,
	runtime_generation bigint NOT NULL CHECK (runtime_generation >= 0),
	message_count bigint NOT NULL CHECK (message_count >= 0),
	through_message_id text COLLATE "C" NOT NULL,
	nonce bytea NOT NULL CHECK (octet_length(nonce) > 0),
	ciphertext bytea NOT NULL CHECK (octet_length(ciphertext) > 0),
	PRIMARY KEY (namespace, session_name),
	FOREIGN KEY (namespace, session_name) REFERENCES sessions (namespace, name) ON DELETE CASCADE
);

-- native_session_operations records each named native operation of a
-- Session: kind 'capture' for SaveSealedNativeSession and 'import' for
-- StageSealedNativeSessionImport, whose receipt it keeps as JSON. A repeated
-- operation is judged against its request digest. The key holds the SHA-256
-- of the operation ID instead of the ID: the namespace, Session name and
-- operation ID may each be 1,024 bytes, more together than a B-tree entry
-- holds. A lookup also compares the ID itself.
CREATE TABLE native_session_operations (
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	kind text COLLATE "C" NOT NULL CHECK (kind IN ('capture', 'import')),
	operation_key bytea NOT NULL CHECK (octet_length(operation_key) = 32),
	operation_id text COLLATE "C" NOT NULL,
	request_digest text COLLATE "C" NOT NULL,
	receipt bytea NOT NULL,
	PRIMARY KEY (namespace, session_name, kind, operation_key),
	FOREIGN KEY (namespace, session_name) REFERENCES sessions (namespace, name) ON DELETE CASCADE
);

-- native_session_deleted_names reserves the name of a Session deleted with
-- native state: no Session of that name is created again.
CREATE TABLE native_session_deleted_names (
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	PRIMARY KEY (namespace, session_name)
);
