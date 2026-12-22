CREATE TABLE gateway_task_cleanup_receipts (
	namespace text COLLATE "C" NOT NULL,
	namespace_uid text COLLATE "C" NOT NULL,
	gateway_name text COLLATE "C" NOT NULL,
	gateway_uid text COLLATE "C" NOT NULL,
	binding_name text COLLATE "C" NOT NULL,
	binding_uid text COLLATE "C" NOT NULL,
	event_id text COLLATE "C" NOT NULL,
	task_name text COLLATE "C" NOT NULL,
	task_uid text COLLATE "C" NOT NULL,
	session_name text COLLATE "C" NOT NULL,
	compacted_at orka_time NOT NULL,
	PRIMARY KEY (namespace, task_uid)
);

CREATE INDEX gateway_events_retention ON gateway_events (updated_at)
	WHERE state IN ('Completed', 'Rejected', 'DeadLettered', 'Expired');
CREATE INDEX gateway_deliveries_retention ON gateway_deliveries (updated_at)
	WHERE state IN ('Delivered', 'Failed', 'DeadLettered', 'Expired');
