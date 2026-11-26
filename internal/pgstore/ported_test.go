package pgstore_test

// ported lists, as regular expressions over the names of storagetest cases
// below the top-level test, the cases this adapter serves so far. Each layer
// adds the cases of the families it ports; the layer that ports the last
// family removes the list.
var ported = []string{
	// Dataset identity, controller ownership, installation binding and the
	// write watermark, except the cases that write through a family not
	// ported yet.
	`describe/describes_the_provider_and_its_dataset$`,
	`controller-epoch-mirror$`,
	`write-watermark/`,
	`installations/`,
	`dataset-binding/(a_detached|another_installation|binds_once|concurrent_binders|one_installation_moves|` +
		`requests_are_validated|the_controller_epoch_advance|the_key_fingerprint)`,
	`dataset-binding/modes_check_the_dataset/(fresh_refuses_a_dataset_that_completed_its_bootstrap|` +
		`migrated_needs_an_imported_dataset|rebind_needs_a_dataset_of_the_installation)$`,
	`controller-ownership/(acknowledged_epoch|advances_only_forward|an_epoch_stored_before)`,
	`durability/declared_failovers_match_the_durability_class$`,
	// The write-catalog cases of the ported writes.
	`(write-envelopes|missing-envelopes|maintenance|durability/restart)/AdvanceWriteWatermark(/|$)`,
}
