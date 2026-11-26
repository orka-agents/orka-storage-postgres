-- The dataset's identity, state and installation binding, the controller
-- epoch, the write watermark and operation receipts. Every statement runs
-- with search_path set to the dataset's schema.

-- orka_time is an exact instant: UTC, nanosecond precision, years 0001 to
-- 9999, in a fixed-width form whose byte order is time order.
CREATE DOMAIN orka_time AS text COLLATE "C"
	CHECK (VALUE ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{9}Z$');

-- orka_time_to_timestamptz converts an orka_time for operators. It drops the
-- sub-microsecond digits.
CREATE FUNCTION orka_time_to_timestamptz(value orka_time) RETURNS timestamptz
	LANGUAGE sql STABLE STRICT PARALLEL SAFE
	RETURN (left(value, 26) || 'Z')::timestamptz;

-- dataset holds exactly one row. It is the guard row of the dataset: every
-- contract write reads it FOR SHARE in the transaction that commits the
-- write, and every change to the dataset's state, binding or controller
-- epoch updates it, so a write that read the old values cannot commit after
-- the change.
CREATE TABLE dataset (
	singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
	dataset_id text COLLATE "C" NOT NULL,
	origin text COLLATE "C" NOT NULL CHECK (origin IN ('new', 'adopted', 'migrated')),
	state text COLLATE "C" NOT NULL CHECK (state IN ('ready', 'migrating', 'importing', 'incompatible')),
	bootstrap_complete boolean NOT NULL DEFAULT false,
	installation_id text COLLATE "C" NOT NULL DEFAULT '',
	record_uid text COLLATE "C" NOT NULL DEFAULT '',
	switch_generation bigint NOT NULL DEFAULT 0 CHECK (switch_generation >= 0),
	key_fingerprint text COLLATE "C" NOT NULL DEFAULT '',
	binding_state text COLLATE "C" NOT NULL DEFAULT '' CHECK (binding_state IN ('', 'bound', 'detached')),
	bound_at orka_time,
	guard_generation bigint NOT NULL DEFAULT 0,
	created_at orka_time NOT NULL
);

-- write_watermark holds the dataset's write watermark once it has advanced.
-- It is kept apart from the guard row, so advancing it does not disturb
-- concurrent writes.
CREATE TABLE write_watermark (
	singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
	value bigint NOT NULL CHECK (value > 0),
	advanced_at orka_time NOT NULL
);

CREATE TABLE controller_epochs (
	name text COLLATE "C" PRIMARY KEY,
	epoch bigint NOT NULL CHECK (epoch > 0),
	holder_id text COLLATE "C" NOT NULL,
	request_digest text COLLATE "C" NOT NULL,
	version bigint NOT NULL CHECK (version > 0),
	acquired_at orka_time NOT NULL,
	updated_at orka_time NOT NULL,
	previous_epoch bigint,
	previous_holder_id text COLLATE "C",
	advanced_at orka_time
);

CREATE TABLE operation_receipts (
	operation_id text COLLATE "C" PRIMARY KEY,
	method text COLLATE "C" NOT NULL,
	request_digest text COLLATE "C" NOT NULL,
	state text COLLATE "C" NOT NULL CHECK (state IN ('committed', 'aborted')),
	fence_name text COLLATE "C" NOT NULL DEFAULT '',
	fence_epoch bigint NOT NULL DEFAULT 0,
	fence_holder text COLLATE "C" NOT NULL DEFAULT '',
	issued_at orka_time NOT NULL,
	recorded_at orka_time NOT NULL,
	result bytea,
	custody_scope text COLLATE "C" NOT NULL DEFAULT '',
	result_cleared boolean NOT NULL DEFAULT false
);

CREATE INDEX operation_receipts_recorded_at ON operation_receipts (recorded_at);

CREATE INDEX operation_receipts_custody_scope ON operation_receipts (custody_scope)
	WHERE custody_scope <> '';
