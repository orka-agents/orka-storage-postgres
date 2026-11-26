package pgstore_test

// ported lists, as regular expressions over the names of storagetest cases
// below the top-level test, the cases this adapter serves so far. Each layer
// adds the cases of the families it ports; the layer that ports the last
// family removes the list.
var ported = []string{
	// Dataset identity, controller ownership, installation binding and the
	// write watermark.
	`describe(/|$)`,
	`controller-epoch-mirror$`,
	`write-watermark/`,
	`installations/`,
	`dataset-binding/`,
	`controller-ownership(/|$)`,
	`durability/declared_failovers_match_the_durability_class$`,
	// Task data: results, plans, prompt result receipts, messages, Task data
	// fences, Task Job authority and artifacts.
	`(results|plans|messages|message-budget|task-data-fences|task-job-authority|result-write-order|artifact-fence)(/|$)`,
	`operation-receipts(/|$)`,
	`(artifacts|artifact-write-order)(/|$)`,
	// The write-catalog cases of the ported writes.
	`(write-envelopes|missing-envelopes|maintenance|durability/restart)/` + portedWrites + `(/|$)`,
}

// portedWrites matches the contract write methods ported so far.
const portedWrites = `(AdvanceWriteWatermark|SaveResult|DeleteResult|SavePromptResultReceipt|SavePlan|DeletePlan|` +
	`SendMessage|ConsumeMessages|DeleteTaskMessages|DeleteParentMessages|RegisterTaskDataFence|ReleaseTaskDataFence|` +
	`RevokeTaskJob|DeleteTaskJobRevocations|SaveArtifact|DeleteArtifacts)`

// waiting lists the cases of ported families that set up or check records
// of a family not ported yet, with the family they wait for.
var waiting = []string{
	// Sessions.
	`controller-ownership/a_write_delayed_past_an_advance_cannot_commit$`,
	`task-data-fences/every_fence-checking_method_refuses_a_stale_fence(/|$)`,
	`operation-receipts/(resolution_refuses_what_it_cannot_settle|concurrent_callers_of_one_operation_see_one_change)$`,
	// Connector custody.
	`operation-receipts/removing_custody_answers_a_replay_of_its_sealed_result_with_a_conflict$`,
}
