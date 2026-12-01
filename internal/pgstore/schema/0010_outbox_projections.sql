-- Outbox projections: the durable, at-least-once delivery records Orka's
-- controller enqueues and its workers claim, deliver and complete.

-- outbox_projections holds one row per projection. A projection is claimed
-- by leasing it: Delivering with a lease owner and expiry. A completion
-- either delivers it, schedules a retry or dead-letters it; a lease that
-- expires makes it claimable again. A SessionTurn's terminal projection is
-- enqueued with its finalization at a deferred availability, which
-- ActivateSessionTurnProjection replaces with the real one. The activation
-- records the turn's finalization digest in activation_digest, apart from
-- the last operation that a completion replaces, so a repeated activation is
-- recognized after the projection's delivery.
--
-- The payload is stored as bytes, exactly as enqueued. Only the ID is
-- indexed alone: the aggregate kind, aggregate ID and projection kind may
-- each be 1,024 bytes, so the aggregate index leaves the projection kind
-- out.
CREATE TABLE outbox_projections (
	id text COLLATE "C" PRIMARY KEY,
	aggregate_kind text COLLATE "C" NOT NULL,
	aggregate_id text COLLATE "C" NOT NULL,
	projection_kind text COLLATE "C" NOT NULL,
	payload_digest text COLLATE "C" NOT NULL,
	payload bytea NOT NULL,
	state text COLLATE "C" NOT NULL CHECK (state IN ('Pending', 'Delivering', 'Delivered', 'DeadLetter')),
	attempts bigint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
	initial_available_at orka_time NOT NULL,
	available_at orka_time NOT NULL,
	lease_owner text COLLATE "C" NOT NULL DEFAULT '',
	lease_expires_at orka_time,
	delivery_digest text COLLATE "C" NOT NULL DEFAULT '',
	last_error text COLLATE "C" NOT NULL DEFAULT '',
	last_operation_id text COLLATE "C" NOT NULL DEFAULT '',
	last_operation_digest text COLLATE "C" NOT NULL DEFAULT '',
	activation_digest text COLLATE "C" NOT NULL DEFAULT '',
	controller_epoch_name text COLLATE "C" NOT NULL,
	controller_epoch bigint NOT NULL CHECK (controller_epoch > 0),
	version bigint NOT NULL CHECK (version > 0),
	created_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	delivered_at orka_time,
	CHECK ((state = 'Delivering' AND lease_owner <> '' AND lease_expires_at IS NOT NULL)
		OR (state <> 'Delivering' AND lease_owner = '' AND lease_expires_at IS NULL)),
	CHECK ((state = 'Delivered' AND delivered_at IS NOT NULL) OR (state <> 'Delivered' AND delivered_at IS NULL))
);

-- A claim takes due projections in availability order: pending ones whose
-- time has come, and delivering ones whose lease has expired.
CREATE INDEX outbox_projections_pending ON outbox_projections (available_at, created_at, id) WHERE state = 'Pending';
CREATE INDEX outbox_projections_leased ON outbox_projections (lease_expires_at) WHERE state = 'Delivering';

-- A SessionTurn's projections are found by their aggregate.
CREATE INDEX outbox_projections_aggregate ON outbox_projections (aggregate_kind, aggregate_id);
