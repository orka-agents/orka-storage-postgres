-- Sessions: their records, locks, chat turn reservations and transcripts.

-- sessions holds one row per Session. The row is the Session's guard: every
-- write that judges or changes its lock, its chat turn reservation or its
-- transcript locks the row first, so writes to one Session take effect one
-- at a time in the order they lock it.
--
-- active_task and active_task_uid name the Task incarnation that holds the
-- lock; active_task_expires_at is set only for a transient lock. chat_turn_id
-- names the chat turn holding a reservation until chat_turn_expires_at. Both
-- expiries are judged on the time a request carries, never on the database
-- clock.
CREATE TABLE sessions (
	namespace text COLLATE "C" NOT NULL,
	name text COLLATE "C" NOT NULL,
	session_type text COLLATE "C" NOT NULL,
	active_task text COLLATE "C" NOT NULL DEFAULT '',
	active_task_uid text COLLATE "C" NOT NULL DEFAULT '',
	active_task_expires_at orka_time,
	chat_turn_id text COLLATE "C" NOT NULL DEFAULT '',
	chat_turn_expires_at orka_time,
	message_count bigint NOT NULL DEFAULT 0 CHECK (message_count >= 0),
	input_tokens bigint NOT NULL DEFAULT 0,
	output_tokens bigint NOT NULL DEFAULT 0,
	cancelled boolean NOT NULL DEFAULT false,
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	PRIMARY KEY (namespace, name)
);

CREATE INDEX sessions_page ON sessions (namespace, created_at DESC, name);

-- session_messages is the transcript. sort_order is the logical order;
-- appended messages take even orders, leaving a gap a later message can be
-- placed in. id breaks no ties within a Session, where sort_order is unique,
-- and orders search results with the same creation time.
CREATE TABLE session_messages (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	message_id text COLLATE "C" NOT NULL,
	sort_order bigint NOT NULL CHECK (sort_order > 0),
	role text COLLATE "C" NOT NULL,
	content text COLLATE "C" NOT NULL,
	name text COLLATE "C",
	input text COLLATE "C",
	tool_calls text COLLATE "C",
	tool_call_id text COLLATE "C",
	source_type text COLLATE "C" NOT NULL DEFAULT '',
	source_ref text COLLATE "C" NOT NULL DEFAULT '',
	metadata_json text COLLATE "C" NOT NULL DEFAULT '{}',
	created_at orka_time NOT NULL,
	UNIQUE (namespace, session_name, message_id),
	UNIQUE (namespace, session_name, sort_order),
	FOREIGN KEY (namespace, session_name) REFERENCES sessions (namespace, name) ON DELETE CASCADE
);

CREATE INDEX session_messages_search ON session_messages (namespace, created_at DESC, id DESC);
