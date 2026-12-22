-- The columns contract revisions 21 and 22 add. Each has a constant
-- default, so adding it rewrites no rows.

-- An event keeps the reply policy it was first admitted with: whether its
-- Task's result may be delivered only by an explicit reply, and the digest
-- of the room link that admitted it.
ALTER TABLE gateway_events
	ADD COLUMN explicit_replies_only boolean NOT NULL DEFAULT false,
	ADD COLUMN room_link_digest text COLLATE "C" NOT NULL DEFAULT '';

-- provenance_json is an opaque string set when the record is created and
-- never changed.
ALTER TABLE github_mutation_records
	ADD COLUMN provenance_json text COLLATE "C" NOT NULL DEFAULT '';
