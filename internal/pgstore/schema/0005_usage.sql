-- Usage accounting: work requests, Task snapshots, counter observations,
-- pull request links and outcomes, and the retention horizon. Each record
-- keeps its JSON in data, which is what readers return; the columns beside it
-- are the fields reports select, join and order by. A field the JSON omits
-- when empty is '' (or 0) in its column.

CREATE TABLE usage_work_requests (
	namespace text COLLATE "C" NOT NULL,
	id text COLLATE "C" NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL,
	monitor_uid text COLLATE "C" NOT NULL,
	repository text COLLATE "C" NOT NULL,
	kind text COLLATE "C" NOT NULL,
	started_at orka_time NOT NULL,
	data text COLLATE "C" NOT NULL,
	PRIMARY KEY (namespace, id)
);

CREATE INDEX usage_work_requests_started ON usage_work_requests (namespace, started_at);

-- last_phase_at is the ObservedAt of the last phase history entry, NULL for
-- an empty history.
CREATE TABLE usage_tasks (
	namespace text COLLATE "C" NOT NULL,
	task_uid text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL,
	work_id text COLLATE "C" NOT NULL,
	repository text COLLATE "C" NOT NULL,
	pr_number bigint NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	phase text COLLATE "C" NOT NULL,
	last_phase_at orka_time,
	started_at orka_time NOT NULL,
	data text COLLATE "C" NOT NULL,
	PRIMARY KEY (namespace, task_uid)
);

CREATE INDEX usage_tasks_started ON usage_tasks (namespace, started_at);
CREATE INDEX usage_tasks_work ON usage_tasks (namespace, work_id);
CREATE INDEX usage_tasks_pr ON usage_tasks (namespace, repository, pr_number);

-- usage_observation_seqs holds, per namespace, the last accounting sequence
-- assigned. A new observation increments it in the transaction that stores
-- the observation, so a recording waits for an earlier one of the namespace
-- that holds its sequence: sequences increase in the order observations
-- commit, and observations with equal times keep that order. Every reader of
-- observations reads one namespace.
CREATE TABLE usage_observation_seqs (
	namespace text COLLATE "C" PRIMARY KEY,
	last_seq bigint NOT NULL CHECK (last_seq > 0)
);

CREATE TABLE usage_observations (
	namespace text COLLATE "C" NOT NULL,
	id text COLLATE "C" NOT NULL,
	recorded_seq bigint NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL,
	task_uid text COLLATE "C" NOT NULL,
	counter_id text COLLATE "C" NOT NULL,
	model text COLLATE "C" NOT NULL,
	observed_at orka_time NOT NULL,
	data text COLLATE "C" NOT NULL,
	PRIMARY KEY (namespace, id),
	UNIQUE (namespace, recorded_seq)
);

CREATE INDEX usage_observations_time ON usage_observations (namespace, observed_at);
CREATE INDEX usage_observations_task ON usage_observations (namespace, task_uid);
CREATE INDEX usage_observations_counter ON usage_observations (namespace, counter_id, observed_at, recorded_seq);

CREATE TABLE usage_pr_links (
	namespace text COLLATE "C" NOT NULL,
	work_id text COLLATE "C" NOT NULL,
	repository text COLLATE "C" NOT NULL,
	number bigint NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL,
	linked_at orka_time NOT NULL,
	data text COLLATE "C" NOT NULL,
	PRIMARY KEY (namespace, work_id, repository, number)
);

CREATE INDEX usage_pr_links_pr ON usage_pr_links (namespace, repository, number);

CREATE TABLE usage_pull_requests (
	namespace text COLLATE "C" NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL,
	repository text COLLATE "C" NOT NULL,
	number bigint NOT NULL,
	observed_at orka_time NOT NULL,
	state text COLLATE "C" NOT NULL,
	merged_at orka_time,
	closed_at orka_time,
	data text COLLATE "C" NOT NULL,
	PRIMARY KEY (namespace, namespace_uid, repository, number, observed_at)
);

-- usage_retention holds at most one row: the latest cutoff retention has
-- applied.
CREATE TABLE usage_retention (
	singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
	retained_since orka_time NOT NULL
);
