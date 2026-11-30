-- Session turns: the open and finalized SessionTurn records of Sessions,
-- and the native state each finalization bound.

-- session_turns holds one row per SessionTurn. id is the canonical ID of the
-- turn's key, a SHA-256 of its fields, so a key names at most one turn and
-- the key's fields, up to 1,024 bytes each, need no index of their own. A
-- turn is created and finalized while its Session's row is locked, so its
-- transcript additions and the Session's counters change together. Session
-- deletion refuses a Session with an open or publication-backed turn and
-- removes the rest. The publication receipt is kept as JSON exactly as Orka
-- sent it.
CREATE TABLE session_turns (
	id text COLLATE "C" PRIMARY KEY,
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	session_uid text COLLATE "C" NOT NULL,
	lease_generation bigint NOT NULL CHECK (lease_generation > 0),
	task_uid text COLLATE "C" NOT NULL,
	attempt bigint NOT NULL CHECK (attempt > 0),
	prompt_id text COLLATE "C" NOT NULL,
	prompt_attempt_id text COLLATE "C" NOT NULL,
	request_digest text COLLATE "C" NOT NULL,
	user_prompt text COLLATE "C" NOT NULL,
	state text COLLATE "C" NOT NULL CHECK (state IN ('Open', 'Finalized')),
	terminal_kind text COLLATE "C" NOT NULL DEFAULT '' CHECK (terminal_kind IN ('', 'AssistantResult', 'OutcomeMarker')),
	terminal_content text COLLATE "C" NOT NULL DEFAULT '',
	finalization_digest text COLLATE "C" NOT NULL DEFAULT '',
	publication_id text COLLATE "C" NOT NULL DEFAULT '',
	publication_receipt bytea,
	projection_id text COLLATE "C" NOT NULL DEFAULT '',
	projection_kind text COLLATE "C" NOT NULL DEFAULT '',
	projection_digest text COLLATE "C" NOT NULL DEFAULT '',
	projection_available_at orka_time,
	controller_epoch_name text COLLATE "C" NOT NULL,
	controller_epoch bigint NOT NULL CHECK (controller_epoch > 0),
	version bigint NOT NULL CHECK (version > 0),
	created_at orka_time NOT NULL,
	finalized_at orka_time,
	updated_at orka_time NOT NULL,
	FOREIGN KEY (namespace, session_name) REFERENCES sessions (namespace, name) ON DELETE RESTRICT,
	CHECK ((state = 'Open' AND terminal_kind = '' AND finalization_digest = '' AND finalized_at IS NULL)
		OR (state = 'Finalized' AND terminal_kind <> '' AND finalization_digest <> '' AND finalized_at IS NOT NULL))
);

CREATE INDEX session_turns_session ON session_turns (namespace, session_name, state);
CREATE INDEX session_turns_session_uid ON session_turns (session_uid);
CREATE INDEX session_turns_task ON session_turns (task_uid);

-- native_session_finalizations records the native state digest a turn's
-- finalization bound. It goes with the Session's native state.
CREATE TABLE native_session_finalizations (
	turn_id text COLLATE "C" PRIMARY KEY,
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	capture_digest text COLLATE "C" NOT NULL,
	FOREIGN KEY (namespace, session_name) REFERENCES sessions (namespace, name) ON DELETE CASCADE
);

CREATE INDEX native_session_finalizations_session ON native_session_finalizations (namespace, session_name);
