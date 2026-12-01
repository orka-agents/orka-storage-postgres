-- Gateway events: the chat messages Gateways admit for Agents, the Sessions
-- they are appended to, and the replies their Tasks project.

-- A Gateway Session is created by the admission of its first event. Its
-- owner is the Gateway: owner_type is 'gateway' and owner_ref names the
-- Gateway UID and GatewayBinding UID, separated by '/'. Sessions created
-- otherwise have no owner.
ALTER TABLE sessions ADD COLUMN owner_type text COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN owner_ref text COLLATE "C" NOT NULL DEFAULT '';

-- gateway_events holds one row per admitted event. An event is claimed by
-- leasing it: Dispatching, with claim_owner and claim_until, until its Task
-- is created. An event whose user message is appended to its Session
-- records the message's transcript_order; the Task's reply and an expiry
-- notice take the order after it. task_runtime_allowed_tools_json is NULL
-- until the Task's tool policy is frozen, and then a JSON list, possibly
-- empty. Identifiers are indexed as they are: a value too large for an
-- index is refused when it is written.
CREATE TABLE gateway_events (
	namespace text COLLATE "C" NOT NULL,
	id text COLLATE "C" NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL DEFAULT '',
	gateway_uid text COLLATE "C" NOT NULL,
	gateway_generation bigint NOT NULL DEFAULT 0,
	gateway_name text COLLATE "C" NOT NULL,
	binding_name text COLLATE "C" NOT NULL DEFAULT '',
	binding_uid text COLLATE "C" NOT NULL DEFAULT '',
	binding_generation bigint NOT NULL DEFAULT 0,
	agent_name text COLLATE "C" NOT NULL DEFAULT '',
	agent_uid text COLLATE "C" NOT NULL DEFAULT '',
	external_event_id text COLLATE "C" NOT NULL,
	protocol_version text COLLATE "C" NOT NULL,
	event_type text COLLATE "C" NOT NULL,
	state text COLLATE "C" NOT NULL CHECK (state IN ('Accepted', 'Queued', 'Dispatching', 'TaskCreated', 'Completed',
		'Rejected', 'DeadLettered', 'Expired')),
	state_message text COLLATE "C" NOT NULL DEFAULT '',
	account_id text COLLATE "C" NOT NULL,
	context_id text COLLATE "C" NOT NULL,
	thread_id text COLLATE "C" NOT NULL DEFAULT '',
	sender_id text COLLATE "C" NOT NULL,
	sender_display_name text COLLATE "C" NOT NULL DEFAULT '',
	text text COLLATE "C" NOT NULL DEFAULT '',
	reply_target text COLLATE "C" NOT NULL DEFAULT '',
	metadata_json text COLLATE "C" NOT NULL DEFAULT '{}',
	session_name text COLLATE "C" NOT NULL DEFAULT '',
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	task_uid text COLLATE "C" NOT NULL DEFAULT '',
	task_runtime_allowed_tools_json text COLLATE "C",
	delivery_id text COLLATE "C" NOT NULL DEFAULT '',
	provider_message_id text COLLATE "C" NOT NULL DEFAULT '',
	trace_parent text COLLATE "C" NOT NULL DEFAULT '',
	trace_state text COLLATE "C" NOT NULL DEFAULT '',
	transcript_order bigint NOT NULL DEFAULT 0,
	attempt_count bigint NOT NULL DEFAULT 0,
	claim_owner text COLLATE "C" NOT NULL DEFAULT '',
	claim_until orka_time,
	next_attempt_at orka_time NOT NULL,
	occurred_at orka_time,
	received_at orka_time NOT NULL,
	expires_at orka_time NOT NULL,
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	completed_at orka_time,
	PRIMARY KEY (namespace, id),
	UNIQUE (namespace, gateway_uid, external_event_id)
);

-- A dispatcher claims due events in arrival order; a Session's events are
-- judged by their transcript order; a Task finds the event that created it;
-- a Gateway's record limits count its events; a listing pages by creation.
CREATE INDEX gateway_events_dispatch ON gateway_events (state, next_attempt_at, received_at);
CREATE INDEX gateway_events_session ON gateway_events (namespace, session_name, state, transcript_order);
CREATE INDEX gateway_events_task ON gateway_events (namespace, task_name, task_uid, created_at DESC);
CREATE INDEX gateway_events_gateway ON gateway_events (namespace, gateway_uid, state);
CREATE INDEX gateway_events_page ON gateway_events (namespace, created_at DESC, id DESC);

-- gateway_event_tombstones keep, after an event's record is compacted, what
-- an admission of the same external event needs to answer it, until
-- expires_at.
CREATE TABLE gateway_event_tombstones (
	namespace text COLLATE "C" NOT NULL,
	gateway_uid text COLLATE "C" NOT NULL,
	external_event_id text COLLATE "C" NOT NULL,
	event_id text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	task_uid text COLLATE "C" NOT NULL DEFAULT '',
	envelope_digest text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL DEFAULT '',
	transcript_order bigint NOT NULL DEFAULT 0,
	expires_at orka_time NOT NULL,
	created_at orka_time NOT NULL,
	PRIMARY KEY (namespace, gateway_uid, external_event_id),
	UNIQUE (namespace, event_id)
);

CREATE INDEX gateway_event_tombstones_expiry ON gateway_event_tombstones (namespace, expires_at);
CREATE INDEX gateway_event_tombstones_task ON gateway_event_tombstones (namespace, task_name, task_uid);

-- gateway_deliveries holds the replies to send back through a Gateway. An
-- event's terminal projection and its expiry create one.
CREATE TABLE gateway_deliveries (
	namespace text COLLATE "C" NOT NULL,
	id text COLLATE "C" NOT NULL,
	idempotency_id text COLLATE "C" NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL DEFAULT '',
	gateway_uid text COLLATE "C" NOT NULL,
	gateway_generation bigint NOT NULL DEFAULT 0,
	gateway_name text COLLATE "C" NOT NULL,
	binding_name text COLLATE "C" NOT NULL DEFAULT '',
	event_id text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL DEFAULT '',
	session_name text COLLATE "C" NOT NULL DEFAULT '',
	kind text COLLATE "C" NOT NULL,
	state text COLLATE "C" NOT NULL CHECK (state IN ('Pending', 'Sending', 'Delivered', 'RetryScheduled', 'Failed',
		'DeadLettered', 'Expired')),
	account_id text COLLATE "C" NOT NULL,
	context_id text COLLATE "C" NOT NULL,
	thread_id text COLLATE "C" NOT NULL DEFAULT '',
	reply_target text COLLATE "C" NOT NULL,
	text text COLLATE "C" NOT NULL,
	metadata_json text COLLATE "C" NOT NULL DEFAULT '{}',
	attempt_count bigint NOT NULL DEFAULT 0,
	max_attempts bigint NOT NULL DEFAULT 10,
	manual_retry_count bigint NOT NULL DEFAULT 0,
	next_attempt_at orka_time NOT NULL,
	expires_at orka_time NOT NULL,
	provider_message_id text COLLATE "C" NOT NULL DEFAULT '',
	trace_parent text COLLATE "C" NOT NULL DEFAULT '',
	trace_state text COLLATE "C" NOT NULL DEFAULT '',
	last_error text COLLATE "C" NOT NULL DEFAULT '',
	claim_owner text COLLATE "C" NOT NULL DEFAULT '',
	claim_until orka_time,
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	delivered_at orka_time,
	PRIMARY KEY (namespace, id),
	UNIQUE (namespace, idempotency_id)
);

-- A sender claims due deliveries in creation order; an event finds its
-- replies; a Session's cleanup checks that none is left.
CREATE INDEX gateway_deliveries_send ON gateway_deliveries (state, next_attempt_at, created_at);
CREATE INDEX gateway_deliveries_event ON gateway_deliveries (namespace, event_id, created_at);
CREATE INDEX gateway_deliveries_session ON gateway_deliveries (namespace, session_name);

-- An admission looks up a retained user message by its ID alone.
CREATE INDEX session_messages_message_id ON session_messages (namespace, message_id);
