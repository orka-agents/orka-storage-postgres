-- Repository monitors: their identity, runs, items, work actions and the
-- workflow records they own.
--
-- Every record table but repository_monitors is keyed by its ID alone, as in
-- the SQLite engine, and read by namespace and ID. Deleting a monitor, or
-- changing its identity, removes its records; recorded readiness statuses
-- outlive it.

CREATE TABLE repository_monitors (
	namespace text COLLATE "C" NOT NULL,
	name text COLLATE "C" NOT NULL,
	uid text COLLATE "C" NOT NULL DEFAULT '',
	repo_url text COLLATE "C" NOT NULL,
	owner text COLLATE "C" NOT NULL DEFAULT '',
	repository text COLLATE "C" NOT NULL DEFAULT '',
	branch text COLLATE "C" NOT NULL DEFAULT '',
	generation bigint NOT NULL DEFAULT 0,
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	PRIMARY KEY (namespace, name)
);

-- A monitor has at most one running run: monitor_runs_running admits one row
-- in phase running per monitor, and decides which of two concurrent runs
-- starts.
CREATE TABLE monitor_runs (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	trigger text COLLATE "C" NOT NULL,
	target_kind text COLLATE "C" NOT NULL DEFAULT '',
	target_number bigint NOT NULL DEFAULT 0,
	target_sha text COLLATE "C" NOT NULL DEFAULT '',
	command_event_id text COLLATE "C" NOT NULL DEFAULT '',
	phase text COLLATE "C" NOT NULL,
	started_at orka_time NOT NULL,
	completed_at orka_time,
	selected_count bigint NOT NULL DEFAULT 0,
	created_task_count bigint NOT NULL DEFAULT 0,
	skipped_count bigint NOT NULL DEFAULT 0,
	error text COLLATE "C" NOT NULL DEFAULT ''
);

CREATE INDEX monitor_runs_page ON monitor_runs (monitor_namespace, started_at DESC, id DESC);
CREATE INDEX monitor_runs_monitor ON monitor_runs (monitor_namespace, monitor_name, started_at DESC, id DESC);
CREATE UNIQUE INDEX monitor_runs_running ON monitor_runs (monitor_namespace, monitor_name) WHERE phase = 'running';

CREATE TABLE monitor_items (
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	kind text COLLATE "C" NOT NULL,
	item_key text COLLATE "C" NOT NULL,
	number bigint NOT NULL DEFAULT 0,
	sha text COLLATE "C" NOT NULL DEFAULT '',
	title text COLLATE "C" NOT NULL DEFAULT '',
	body text COLLATE "C" NOT NULL DEFAULT '',
	html_url text COLLATE "C" NOT NULL DEFAULT '',
	author text COLLATE "C" NOT NULL DEFAULT '',
	state text COLLATE "C" NOT NULL DEFAULT '',
	labels_json text COLLATE "C" NOT NULL DEFAULT '[]',
	snapshot_digest text COLLATE "C" NOT NULL DEFAULT '',
	github_updated_at orka_time NOT NULL,
	workflow_phase text COLLATE "C" NOT NULL DEFAULT '',
	linked_pr_number bigint NOT NULL DEFAULT 0,
	last_command_id text COLLATE "C" NOT NULL DEFAULT '',
	last_command_intent text COLLATE "C" NOT NULL DEFAULT '',
	last_action_id text COLLATE "C" NOT NULL DEFAULT '',
	last_action_kind text COLLATE "C" NOT NULL DEFAULT '',
	last_action_task_name text COLLATE "C" NOT NULL DEFAULT '',
	base_branch text COLLATE "C" NOT NULL DEFAULT '',
	head_branch text COLLATE "C" NOT NULL DEFAULT '',
	head_sha text COLLATE "C" NOT NULL DEFAULT '',
	base_sha text COLLATE "C" NOT NULL DEFAULT '',
	draft boolean NOT NULL DEFAULT false,
	mergeable_state text COLLATE "C" NOT NULL DEFAULT '',
	ci_state text COLLATE "C" NOT NULL DEFAULT '',
	skip_reason text COLLATE "C" NOT NULL DEFAULT '',
	last_review_id text COLLATE "C" NOT NULL DEFAULT '',
	last_reviewed_head_sha text COLLATE "C" NOT NULL DEFAULT '',
	last_verdict text COLLATE "C" NOT NULL DEFAULT '',
	repair_state text COLLATE "C" NOT NULL DEFAULT '',
	automerge_state text COLLATE "C" NOT NULL DEFAULT '',
	status_comment_id text COLLATE "C" NOT NULL DEFAULT '',
	status_comment_url text COLLATE "C" NOT NULL DEFAULT '',
	last_publish_id text COLLATE "C" NOT NULL DEFAULT '',
	last_publish_phase text COLLATE "C" NOT NULL DEFAULT '',
	last_publish_reason text COLLATE "C" NOT NULL DEFAULT '',
	last_publish_url text COLLATE "C" NOT NULL DEFAULT '',
	updated_at orka_time NOT NULL,
	last_seen_at orka_time NOT NULL,
	PRIMARY KEY (monitor_namespace, monitor_name, kind, item_key)
);

CREATE INDEX monitor_items_page ON monitor_items (monitor_namespace, updated_at DESC, item_key);

-- An active work action (queued, leased, running or retry_pending) holds its
-- dedupe key: work_actions_dedupe admits one per monitor and key.
CREATE TABLE work_actions (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	run_id text COLLATE "C" NOT NULL DEFAULT '',
	command_event_id text COLLATE "C" NOT NULL DEFAULT '',
	monitor_generation bigint NOT NULL DEFAULT 0,
	target_kind text COLLATE "C" NOT NULL DEFAULT '',
	target_number bigint NOT NULL DEFAULT 0,
	target_sha text COLLATE "C" NOT NULL DEFAULT '',
	target_snapshot_digest text COLLATE "C" NOT NULL DEFAULT '',
	intent text COLLATE "C" NOT NULL DEFAULT '',
	desired_action text COLLATE "C" NOT NULL DEFAULT '',
	depends_on_action_id text COLLATE "C" NOT NULL DEFAULT '',
	dedupe_key text COLLATE "C" NOT NULL DEFAULT '',
	idempotency_key text COLLATE "C" NOT NULL DEFAULT '',
	status text COLLATE "C" NOT NULL DEFAULT '',
	phase text COLLATE "C" NOT NULL DEFAULT '',
	attempt bigint NOT NULL DEFAULT 0,
	lease_owner text COLLATE "C" NOT NULL DEFAULT '',
	lease_expires_at orka_time,
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	blocked_reason text COLLATE "C" NOT NULL DEFAULT '',
	error text COLLATE "C" NOT NULL DEFAULT '',
	artifact_ids text COLLATE "C" NOT NULL DEFAULT '',
	payload_digest text COLLATE "C" NOT NULL DEFAULT '',
	metadata_json text COLLATE "C" NOT NULL DEFAULT '{}',
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	completed_at orka_time
);

CREATE INDEX work_actions_page ON work_actions (monitor_namespace, updated_at DESC, id DESC);
CREATE INDEX work_actions_target ON work_actions (monitor_namespace, monitor_name, target_kind, target_number, status);
CREATE UNIQUE INDEX work_actions_dedupe ON work_actions (monitor_namespace, monitor_name, dedupe_key)
	WHERE dedupe_key <> '' AND status IN ('queued', 'leased', 'running', 'retry_pending');

CREATE TABLE action_records (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	kind text COLLATE "C" NOT NULL,
	number bigint NOT NULL DEFAULT 0,
	action_kind text COLLATE "C" NOT NULL,
	snapshot_digest text COLLATE "C" NOT NULL DEFAULT '',
	head_sha text COLLATE "C" NOT NULL DEFAULT '',
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	command_event_id text COLLATE "C" NOT NULL DEFAULT '',
	work_action_id text COLLATE "C" NOT NULL DEFAULT '',
	monitor_generation bigint NOT NULL DEFAULT 0,
	verdict text COLLATE "C" NOT NULL DEFAULT '',
	confidence text COLLATE "C" NOT NULL DEFAULT '',
	summary text COLLATE "C" NOT NULL DEFAULT '',
	payload_json text COLLATE "C" NOT NULL DEFAULT '{}',
	payload_digest text COLLATE "C" NOT NULL DEFAULT '',
	created_at orka_time NOT NULL
);

CREATE INDEX action_records_page ON action_records (monitor_namespace, created_at DESC, id DESC);

CREATE TABLE review_records (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	kind text COLLATE "C" NOT NULL,
	number bigint NOT NULL DEFAULT 0,
	head_sha text COLLATE "C" NOT NULL DEFAULT '',
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	task_namespace text COLLATE "C" NOT NULL DEFAULT '',
	verdict text COLLATE "C" NOT NULL DEFAULT '',
	confidence text COLLATE "C" NOT NULL DEFAULT '',
	repairable boolean NOT NULL DEFAULT false,
	security_status text COLLATE "C" NOT NULL DEFAULT '',
	findings_json text COLLATE "C" NOT NULL DEFAULT '[]',
	summary text COLLATE "C" NOT NULL DEFAULT '',
	suggested_comment text COLLATE "C" NOT NULL DEFAULT '',
	validation_task text COLLATE "C" NOT NULL DEFAULT '',
	validation_image text COLLATE "C" NOT NULL DEFAULT '',
	validation_command_digest text COLLATE "C" NOT NULL DEFAULT '',
	validation_status text COLLATE "C" NOT NULL DEFAULT '',
	validation_evidence text COLLATE "C" NOT NULL DEFAULT '',
	rendered_comment text COLLATE "C" NOT NULL DEFAULT '',
	marker text COLLATE "C" NOT NULL DEFAULT '',
	github_review_id text COLLATE "C" NOT NULL DEFAULT '',
	github_comment_id text COLLATE "C" NOT NULL DEFAULT '',
	github_comment_url text COLLATE "C" NOT NULL DEFAULT '',
	created_at orka_time NOT NULL
);

CREATE INDEX review_records_page ON review_records (monitor_namespace, created_at DESC, id DESC);

-- One head of an item has at most one publication started or succeeded, and
-- at most one succeeded.
CREATE TABLE review_publish_records (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	item_kind text COLLATE "C" NOT NULL DEFAULT '',
	item_number bigint NOT NULL DEFAULT 0,
	head_sha text COLLATE "C" NOT NULL DEFAULT '',
	run_id text COLLATE "C" NOT NULL DEFAULT '',
	review_task_name text COLLATE "C" NOT NULL DEFAULT '',
	review_record_id text COLLATE "C" NOT NULL DEFAULT '',
	phase text COLLATE "C" NOT NULL DEFAULT '',
	event text COLLATE "C" NOT NULL DEFAULT '',
	github_review_id text COLLATE "C" NOT NULL DEFAULT '',
	github_review_url text COLLATE "C" NOT NULL DEFAULT '',
	body_digest text COLLATE "C" NOT NULL DEFAULT '',
	inline_comment_count bigint NOT NULL DEFAULT 0,
	skip_reason text COLLATE "C" NOT NULL DEFAULT '',
	error text COLLATE "C" NOT NULL DEFAULT '',
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL
);

CREATE INDEX review_publish_records_page ON review_publish_records (monitor_namespace, updated_at DESC, id DESC);
CREATE UNIQUE INDEX review_publish_records_succeeded_head
	ON review_publish_records (monitor_namespace, monitor_name, item_kind, item_number, head_sha)
	WHERE phase = 'succeeded';
CREATE UNIQUE INDEX review_publish_records_active_head
	ON review_publish_records (monitor_namespace, monitor_name, item_kind, item_number, head_sha)
	WHERE phase IN ('started', 'succeeded');

CREATE TABLE command_events (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	repo text COLLATE "C" NOT NULL DEFAULT '',
	kind text COLLATE "C" NOT NULL DEFAULT '',
	number bigint NOT NULL DEFAULT 0,
	source text COLLATE "C" NOT NULL DEFAULT '',
	delivery_id text COLLATE "C" NOT NULL DEFAULT '',
	label text COLLATE "C" NOT NULL DEFAULT '',
	monitor_generation bigint NOT NULL DEFAULT 0,
	dedupe_key text COLLATE "C" NOT NULL DEFAULT '',
	idempotency_key text COLLATE "C" NOT NULL DEFAULT '',
	comment_id text COLLATE "C" NOT NULL DEFAULT '',
	comment_url text COLLATE "C" NOT NULL DEFAULT '',
	author text COLLATE "C" NOT NULL DEFAULT '',
	author_association text COLLATE "C" NOT NULL DEFAULT '',
	permission text COLLATE "C" NOT NULL DEFAULT '',
	command text COLLATE "C" NOT NULL DEFAULT '',
	intent text COLLATE "C" NOT NULL DEFAULT '',
	head_sha text COLLATE "C" NOT NULL DEFAULT '',
	issue_snapshot_digest text COLLATE "C" NOT NULL DEFAULT '',
	status text COLLATE "C" NOT NULL DEFAULT '',
	status_comment_id text COLLATE "C" NOT NULL DEFAULT '',
	created_repair_job_id text COLLATE "C" NOT NULL DEFAULT '',
	created_at orka_time NOT NULL,
	processed_at orka_time,
	error text COLLATE "C" NOT NULL DEFAULT '',
	UNIQUE (monitor_namespace, monitor_name, comment_id, command, head_sha)
);

CREATE INDEX command_events_page ON command_events (monitor_namespace, created_at DESC, id DESC);
CREATE UNIQUE INDEX command_events_dedupe ON command_events (monitor_namespace, monitor_name, dedupe_key)
	WHERE dedupe_key <> '';

CREATE TABLE implementation_jobs (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	repo text COLLATE "C" NOT NULL DEFAULT '',
	issue_number bigint NOT NULL DEFAULT 0,
	plan_id text COLLATE "C" NOT NULL DEFAULT '',
	snapshot_digest text COLLATE "C" NOT NULL DEFAULT '',
	phase text COLLATE "C" NOT NULL DEFAULT '',
	attempt bigint NOT NULL DEFAULT 0,
	branch text COLLATE "C" NOT NULL DEFAULT '',
	patch_artifact_id text COLLATE "C" NOT NULL DEFAULT '',
	pr_number bigint NOT NULL DEFAULT 0,
	validation_state text COLLATE "C" NOT NULL DEFAULT '',
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	mutation_task_name text COLLATE "C" NOT NULL DEFAULT '',
	command_event_id text COLLATE "C" NOT NULL DEFAULT '',
	work_action_id text COLLATE "C" NOT NULL DEFAULT '',
	monitor_generation bigint NOT NULL DEFAULT 0,
	error text COLLATE "C" NOT NULL DEFAULT '',
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	completed_at orka_time
);

CREATE INDEX implementation_jobs_page ON implementation_jobs (monitor_namespace, updated_at DESC, id DESC);

CREATE TABLE github_mutation_records (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	run_id text COLLATE "C" NOT NULL DEFAULT '',
	command_event_id text COLLATE "C" NOT NULL DEFAULT '',
	work_action_id text COLLATE "C" NOT NULL DEFAULT '',
	monitor_generation bigint NOT NULL DEFAULT 0,
	operation text COLLATE "C" NOT NULL,
	target_kind text COLLATE "C" NOT NULL DEFAULT '',
	target_number bigint NOT NULL DEFAULT 0,
	target_sha text COLLATE "C" NOT NULL DEFAULT '',
	actor text COLLATE "C" NOT NULL DEFAULT '',
	reason text COLLATE "C" NOT NULL DEFAULT '',
	request_digest text COLLATE "C" NOT NULL DEFAULT '',
	github_url text COLLATE "C" NOT NULL DEFAULT '',
	github_request_id text COLLATE "C" NOT NULL DEFAULT '',
	external_id text COLLATE "C" NOT NULL DEFAULT '',
	status text COLLATE "C" NOT NULL DEFAULT '',
	error text COLLATE "C" NOT NULL DEFAULT '',
	pending_at orka_time,
	created_at orka_time NOT NULL
);

CREATE INDEX github_mutation_records_page ON github_mutation_records (monitor_namespace, created_at DESC, id DESC);
CREATE INDEX github_mutation_records_operation_sha ON github_mutation_records (operation, target_sha, created_at DESC, id DESC);

CREATE TABLE repair_jobs (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	repo text COLLATE "C" NOT NULL DEFAULT '',
	pr_number bigint NOT NULL DEFAULT 0,
	intent text COLLATE "C" NOT NULL DEFAULT '',
	source text COLLATE "C" NOT NULL DEFAULT '',
	head_sha text COLLATE "C" NOT NULL DEFAULT '',
	base_sha text COLLATE "C" NOT NULL DEFAULT '',
	base_branch text COLLATE "C" NOT NULL DEFAULT '',
	phase text COLLATE "C" NOT NULL DEFAULT '',
	repair_count_pr bigint NOT NULL DEFAULT 0,
	repair_count_head bigint NOT NULL DEFAULT 0,
	validation_attempts bigint NOT NULL DEFAULT 0,
	review_fix_attempts bigint NOT NULL DEFAULT 0,
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	branch text COLLATE "C" NOT NULL DEFAULT '',
	pushed_sha text COLLATE "C" NOT NULL DEFAULT '',
	last_error text COLLATE "C" NOT NULL DEFAULT '',
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	completed_at orka_time
);

CREATE INDEX repair_jobs_page ON repair_jobs (monitor_namespace, updated_at DESC, id DESC);

CREATE TABLE monitor_events (
	id text COLLATE "C" PRIMARY KEY,
	monitor_namespace text COLLATE "C" NOT NULL,
	monitor_name text COLLATE "C" NOT NULL,
	run_id text COLLATE "C" NOT NULL DEFAULT '',
	item_kind text COLLATE "C" NOT NULL DEFAULT '',
	item_number bigint NOT NULL DEFAULT 0,
	item_sha text COLLATE "C" NOT NULL DEFAULT '',
	event_type text COLLATE "C" NOT NULL,
	actor text COLLATE "C" NOT NULL DEFAULT '',
	summary text COLLATE "C" NOT NULL DEFAULT '',
	metadata_json text COLLATE "C" NOT NULL DEFAULT '{}',
	created_at orka_time NOT NULL
);

CREATE INDEX monitor_events_page ON monitor_events (monitor_namespace, created_at DESC, id DESC);
