CREATE TABLE teammate_generations (
	singleton integer PRIMARY KEY CHECK (singleton = 1),
	last_generation bigint NOT NULL
);

CREATE TABLE teammate_claims (
	namespace text COLLATE "C" NOT NULL,
	teammate_uid text COLLATE "C" NOT NULL,
	issuer text COLLATE "C" NOT NULL,
	subject text COLLATE "C" NOT NULL,
	agent_uid text COLLATE "C" NOT NULL,
	service_account_uid text COLLATE "C" NOT NULL,
	state text COLLATE "C" NOT NULL CHECK (state IN ('Pending', 'Held', 'Suspended', 'Retiring')),
	generation bigint NOT NULL CHECK (generation > 0),
	stop_generation bigint NOT NULL CHECK (stop_generation > 0),
	hourly_limit bigint NOT NULL,
	wake_hourly_limit bigint NOT NULL,
	wake_daily_limit bigint NOT NULL,
	rotate_at_messages bigint NOT NULL,
	retain_epochs bigint NOT NULL,
	max_age_ns bigint NOT NULL,
	last_wake_at_ns bigint NOT NULL DEFAULT 0,
	purged integer NOT NULL DEFAULT 0 CHECK (purged IN (0, 1)),
	created_at_ns bigint NOT NULL,
	updated_at_ns bigint NOT NULL,
	PRIMARY KEY (namespace, teammate_uid)
);

CREATE UNIQUE INDEX idx_teammate_claims_agent ON teammate_claims (agent_uid);
CREATE UNIQUE INDEX idx_teammate_claims_service_account ON teammate_claims (service_account_uid);

CREATE TABLE teammate_conversations (
	namespace text COLLATE "C" NOT NULL,
	teammate_uid text COLLATE "C" NOT NULL,
	epoch bigint NOT NULL,
	next_order bigint NOT NULL,
	completed_sequence bigint NOT NULL DEFAULT 0,
	last_claim_generation bigint NOT NULL DEFAULT 0,
	created_at_ns bigint NOT NULL,
	PRIMARY KEY (namespace, teammate_uid)
);

CREATE TABLE teammate_epochs (
	namespace text COLLATE "C" NOT NULL,
	teammate_uid text COLLATE "C" NOT NULL,
	epoch bigint NOT NULL,
	charter_digest text COLLATE "C" NOT NULL DEFAULT '',
	soul_digest text COLLATE "C" NOT NULL DEFAULT '',
	soul_pinned integer NOT NULL DEFAULT 0 CHECK (soul_pinned IN (0, 1)),
	end_order bigint NOT NULL DEFAULT 0,
	created_at_ns bigint NOT NULL,
	PRIMARY KEY (namespace, teammate_uid, epoch)
);

CREATE TABLE teammate_entries (
	namespace text COLLATE "C" NOT NULL,
	teammate_uid text COLLATE "C" NOT NULL,
	entry_id text COLLATE "C" NOT NULL,
	kind text COLLATE "C" NOT NULL CHECK (kind IN ('message', 'wake')),
	state text COLLATE "C" NOT NULL CHECK (state IN ('Queued', 'Claimed', 'Bound', 'Running', 'Staged', 'Completed')),
	outcome text COLLATE "C" NOT NULL DEFAULT '',
	epoch bigint NOT NULL,
	input_id text COLLATE "C" NOT NULL,
	input_order bigint NOT NULL,
	reply_id text COLLATE "C" NOT NULL DEFAULT '',
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	task_uid text COLLATE "C" NOT NULL DEFAULT '',
	attempt_id text COLLATE "C" NOT NULL DEFAULT '',
	claim_generation bigint NOT NULL DEFAULT 0,
	stop_generation bigint NOT NULL DEFAULT 0,
	replay_boundary bigint NOT NULL DEFAULT 0,
	completed_sequence bigint NOT NULL DEFAULT 0,
	lease_until_ns bigint NOT NULL DEFAULT 0,
	soul_digest text COLLATE "C" NOT NULL DEFAULT '',
	charter_digest text COLLATE "C" NOT NULL DEFAULT '',
	created_at_ns bigint NOT NULL,
	PRIMARY KEY (namespace, teammate_uid, entry_id)
);

CREATE UNIQUE INDEX idx_teammate_entries_active ON teammate_entries (namespace, teammate_uid)
	WHERE state IN ('Claimed', 'Bound', 'Running', 'Staged');
CREATE INDEX idx_teammate_entries_queue ON teammate_entries (namespace, teammate_uid, state, input_order);
CREATE INDEX idx_teammate_entries_completed ON teammate_entries (namespace, teammate_uid, epoch, completed_sequence);

CREATE TABLE teammate_messages (
	namespace text COLLATE "C" NOT NULL,
	teammate_uid text COLLATE "C" NOT NULL,
	message_id text COLLATE "C" NOT NULL,
	entry_id text COLLATE "C" NOT NULL,
	reply_to text COLLATE "C" NOT NULL DEFAULT '',
	message_order bigint NOT NULL,
	epoch bigint NOT NULL,
	kind text COLLATE "C" NOT NULL,
	role text COLLATE "C" NOT NULL,
	sender_issuer text COLLATE "C" NOT NULL DEFAULT '',
	sender_subject text COLLATE "C" NOT NULL DEFAULT '',
	sender_method text COLLATE "C" NOT NULL DEFAULT '',
	channel text COLLATE "C" NOT NULL,
	schema_version integer NOT NULL,
	body text COLLATE "C" NOT NULL,
	created_at_ns bigint NOT NULL,
	PRIMARY KEY (namespace, teammate_uid, message_id)
);

CREATE UNIQUE INDEX idx_teammate_messages_order ON teammate_messages (namespace, teammate_uid, message_order);
CREATE INDEX idx_teammate_messages_entry ON teammate_messages (namespace, teammate_uid, entry_id);

CREATE TABLE teammate_stages (
	namespace text COLLATE "C" NOT NULL,
	teammate_uid text COLLATE "C" NOT NULL,
	entry_id text COLLATE "C" NOT NULL,
	attempt_id text COLLATE "C" NOT NULL,
	claim_generation bigint NOT NULL,
	body text COLLATE "C" NOT NULL,
	created_at_ns bigint NOT NULL,
	PRIMARY KEY (namespace, teammate_uid, entry_id)
);

CREATE TABLE teammate_receipts (
	namespace text COLLATE "C" NOT NULL,
	teammate_uid text COLLATE "C" NOT NULL,
	key_digest text COLLATE "C" NOT NULL,
	request_digest text COLLATE "C" NOT NULL,
	entry_id text COLLATE "C" NOT NULL DEFAULT '',
	kind text COLLATE "C" NOT NULL,
	outcome text COLLATE "C" NOT NULL DEFAULT '',
	accepted integer NOT NULL CHECK (accepted IN (0, 1)),
	created_at_ns bigint NOT NULL,
	PRIMARY KEY (namespace, teammate_uid, key_digest)
);

CREATE INDEX idx_teammate_receipts_quota ON teammate_receipts (namespace, teammate_uid, kind, accepted, created_at_ns);
CREATE INDEX idx_teammate_receipts_entry ON teammate_receipts (namespace, teammate_uid, entry_id)
	WHERE entry_id <> '';
