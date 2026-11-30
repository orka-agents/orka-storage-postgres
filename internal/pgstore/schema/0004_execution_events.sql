-- Execution events: per-Task event streams and the per-Session sequence that
-- orders a Session's events across its Tasks.

-- execution_event_streams holds the last sequence assigned in each stream. An
-- append increments it in the transaction that stores the event, so an append
-- waits for an earlier one to the same stream: sequences increase in the
-- order events commit, and a reader paging by sequence never sees an event
-- below one it has already read. Deleting a stream deletes its row, so a new
-- stream of the same name starts again at 1, as in the SQLite engine.
CREATE TABLE execution_event_streams (
	namespace text COLLATE "C" NOT NULL,
	stream_type text COLLATE "C" NOT NULL,
	stream_id text COLLATE "C" NOT NULL,
	last_seq bigint NOT NULL CHECK (last_seq > 0),
	PRIMARY KEY (namespace, stream_type, stream_id)
);

-- execution_event_session_sequences holds the last Session sequence assigned
-- to a Session's events, in the same way. It outlives the deletion of a
-- stream, so Session sequences are never reused; deleting the Session
-- deletes it.
CREATE TABLE execution_event_session_sequences (
	namespace text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	latest_seq bigint NOT NULL CHECK (latest_seq > 0),
	PRIMARY KEY (namespace, session_name)
);

-- execution_events keeps content_json as bytes, exactly as appended.
-- session_seq is 0 for an event without a Session.
CREATE TABLE execution_events (
	namespace text COLLATE "C" NOT NULL,
	stream_type text COLLATE "C" NOT NULL,
	stream_id text COLLATE "C" NOT NULL,
	seq bigint NOT NULL CHECK (seq > 0),
	id text COLLATE "C" NOT NULL UNIQUE,
	session_seq bigint NOT NULL DEFAULT 0 CHECK (session_seq >= 0),
	dedupe_key text COLLATE "C" NOT NULL DEFAULT '',
	type text COLLATE "C" NOT NULL,
	severity text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	session_name text COLLATE "C" NOT NULL DEFAULT '',
	agent_name text COLLATE "C" NOT NULL DEFAULT '',
	tool_name text COLLATE "C" NOT NULL DEFAULT '',
	tool_call_id text COLLATE "C" NOT NULL DEFAULT '',
	summary text COLLATE "C" NOT NULL DEFAULT '',
	content_json bytea,
	content_text text COLLATE "C" NOT NULL DEFAULT '',
	truncation_json text COLLATE "C",
	created_at orka_time NOT NULL,
	PRIMARY KEY (namespace, stream_type, stream_id, seq)
);

CREATE UNIQUE INDEX execution_events_dedupe_key ON execution_events (namespace, stream_type, stream_id, dedupe_key)
	WHERE dedupe_key <> '';
CREATE INDEX execution_events_type ON execution_events (namespace, stream_type, stream_id, type, seq);
CREATE INDEX execution_events_task ON execution_events (namespace, task_name, seq);
CREATE INDEX execution_events_session ON execution_events (namespace, session_name, session_seq);
