-- Task data: results, prompt result receipts, plans, inter-agent messages and
-- artifacts, with the cleanup generations and Job revocations that fence
-- access to them.

-- task_data_namespaces is the guard row of a namespace's Task data. A fenced
-- write reads it FOR SHARE, creating it at generation 0 when it is missing,
-- and every change that can invalidate a fence in the namespace updates it:
-- a cleanup advances generation, and a Job revocation or a released Task
-- registration advances revision. A fenced write that read the old values
-- therefore cannot commit after the change.
CREATE TABLE task_data_namespaces (
	namespace text COLLATE "C" PRIMARY KEY,
	generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
	revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0)
);

-- task_data_tasks registers a Task at a cleanup generation. A Task without a
-- row has its namespace's generation.
CREATE TABLE task_data_tasks (
	namespace text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL,
	generation bigint NOT NULL CHECK (generation >= 0),
	PRIMARY KEY (namespace, task_name)
);

-- task_job_revocations survive ordinary cleanup; DeleteTaskJobRevocations,
-- the Task finalizer's last step, removes them.
CREATE TABLE task_job_revocations (
	namespace text COLLATE "C" NOT NULL,
	task_uid text COLLATE "C" NOT NULL,
	job_uid text COLLATE "C" NOT NULL,
	PRIMARY KEY (namespace, task_uid, job_uid)
);

-- results keep the order stamp (epoch, sequence) of the write that stored
-- them: a replacement applies only with a greater stamp.
CREATE TABLE results (
	namespace text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL,
	data bytea NOT NULL,
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	write_epoch bigint NOT NULL,
	write_seq bigint NOT NULL,
	PRIMARY KEY (namespace, task_name)
);

CREATE TABLE prompt_result_receipts (
	attempt_id text COLLATE "C" PRIMARY KEY,
	namespace text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL,
	operation_id text COLLATE "C" NOT NULL,
	operation_digest text COLLATE "C" NOT NULL,
	data bytea NOT NULL
);

CREATE INDEX prompt_result_receipts_task ON prompt_result_receipts (namespace, task_name);

CREATE TABLE plan_states (
	namespace text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL,
	iteration bigint NOT NULL,
	summary text COLLATE "C" NOT NULL,
	progress_pct bigint NOT NULL,
	goal_complete boolean NOT NULL,
	plan_document text COLLATE "C" NOT NULL,
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	PRIMARY KEY (namespace, task_name)
);

-- message_ids holds the last message ID assigned. A send increments it in the
-- transaction that stores the message, so a send waits for an earlier one
-- that holds its ID: IDs increase in the order messages commit, and a reader
-- never sees a message whose ID is lower than one it has already read. IDs
-- are never reused.
CREATE TABLE message_ids (
	singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
	last_id bigint NOT NULL CHECK (last_id >= 0)
);

INSERT INTO message_ids (last_id) VALUES (0);

CREATE TABLE messages (
	id bigint PRIMARY KEY,
	namespace text COLLATE "C" NOT NULL,
	from_task text COLLATE "C" NOT NULL,
	to_task text COLLATE "C" NOT NULL,
	parent_task text COLLATE "C" NOT NULL,
	content text COLLATE "C" NOT NULL,
	read boolean NOT NULL DEFAULT false,
	created_at orka_time NOT NULL
);

CREATE INDEX messages_inbox ON messages (namespace, parent_task, id) WHERE NOT read;
CREATE INDEX messages_parent ON messages (namespace, parent_task);
CREATE INDEX messages_from_task ON messages (namespace, from_task);
CREATE INDEX messages_to_task ON messages (namespace, to_task);

CREATE TABLE artifacts (
	namespace text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL,
	filename text COLLATE "C" NOT NULL,
	content_type text COLLATE "C" NOT NULL,
	size bigint NOT NULL,
	data bytea NOT NULL,
	created_at orka_time NOT NULL,
	write_epoch bigint NOT NULL,
	write_seq bigint NOT NULL,
	PRIMARY KEY (namespace, task_name, filename)
);
