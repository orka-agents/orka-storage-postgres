-- Session control: the cross-store cleanup of a Session, the turn cleanup
-- receipts it archives, Session lineages, and the Session identity anchor.

-- control_session_uid is the Kubernetes Session UID bound to a transcript,
-- or empty for a transcript-only Session. Cleanup of a bound Session must
-- name the same UID.
ALTER TABLE sessions ADD COLUMN control_session_uid text COLLATE "C" NOT NULL DEFAULT '';

-- The identity anchor, which only EnsureSessionSoulWithLock writes, takes
-- order 0, before every message; every other message keeps a positive order.
ALTER TABLE session_messages DROP CONSTRAINT session_messages_sort_order_check;
ALTER TABLE session_messages ADD CONSTRAINT session_messages_sort_order_check
	CHECK (sort_order > 0 OR (sort_order = 0 AND message_id = 'orka:soul-context'));

-- session_cleanup_intents holds the durable deletion plan of a Session
-- between its preparation and its completion. plan is the plan's JSON as
-- prepared; session_uid repeats its Session UID so a UID fence is one index
-- lookup. Preparing an intent locks the Session's row first, as every write
-- the intent refuses does.
CREATE TABLE session_cleanup_intents (
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	session_uid text COLLATE "C" NOT NULL DEFAULT '',
	operation_id text COLLATE "C" NOT NULL,
	operation_digest text COLLATE "C" NOT NULL,
	plan bytea NOT NULL,
	created_at orka_time NOT NULL,
	PRIMARY KEY (namespace, session_name)
);

CREATE INDEX session_cleanup_intents_uid ON session_cleanup_intents (session_uid) WHERE session_uid <> '';

-- session_cleanup_completions is the tombstone a completed cleanup leaves.
-- A Session UID is deleted at most once.
CREATE TABLE session_cleanup_completions (
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	session_uid text COLLATE "C" NOT NULL DEFAULT '',
	operation_id text COLLATE "C" NOT NULL,
	operation_digest text COLLATE "C" NOT NULL,
	completed_at orka_time NOT NULL,
	PRIMARY KEY (namespace, session_name)
);

CREATE UNIQUE INDEX session_cleanup_completions_uid ON session_cleanup_completions (session_uid) WHERE session_uid <> '';

-- session_turn_cleanup_receipts keep the finalization evidence of the turns
-- of a deleted Session. receipt is the receipt's JSON and receipt_digest its
-- canonical digest.
CREATE TABLE session_turn_cleanup_receipts (
	turn_id text COLLATE "C" PRIMARY KEY,
	prompt_attempt_id text COLLATE "C" NOT NULL UNIQUE,
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	session_uid text COLLATE "C" NOT NULL,
	receipt_digest text COLLATE "C" NOT NULL,
	receipt bytea NOT NULL
);

CREATE INDEX session_turn_cleanup_receipts_session ON session_turn_cleanup_receipts (namespace, session_name);

-- session_lineages project the execution protocol and runtime identity of a
-- Session, as Kubernetes established them.
CREATE TABLE session_lineages (
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL,
	session_uid text COLLATE "C" NOT NULL UNIQUE,
	contract_version text COLLATE "C" NOT NULL CHECK (contract_version IN ('orka.harness.v1', 'orka.harness.v2')),
	lineage_generation bigint NOT NULL CHECK (lineage_generation > 0),
	runtime_identity text COLLATE "C" NOT NULL,
	config_digest text COLLATE "C" NOT NULL DEFAULT '',
	version bigint NOT NULL CHECK (version > 0),
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	PRIMARY KEY (namespace, session_name)
);
