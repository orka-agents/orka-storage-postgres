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
	// Sessions: records, transcripts, locks, chat turns and lease clocks.
	`(sessions|session-locks|chat-turns|lease-clocks)(/|$)`,
	// Sealed records: execution snapshots and native Session state.
	`(sealed-snapshots|sealed-native-sessions)(/|$)`,
	// Session turns: turn records and their finalization.
	`session-turn-records(/|$)`,
	// Session control: soul, lineage and cleanup persistence.
	`(session-soul|session-lineage|session-cleanup-persistence)(/|$)`,
	// The Session cleanup protocols, which use only those families.
	`protocols/P4_(Session_cleanup|transcript-only_Session_cleanup)$`,
	// Execution events, single and grouped.
	`(execution-events|grouped-execution-events)(/|$)`,
	// Usage accounting, and the usage cases of the cross-cutting families.
	`usage(/|$)`,
	`timestamps/usage_records$`,
	`concurrency/a_usage_observation_replayed_during_retention_is_recorded$`,
	// Repository monitors: monitors, runs, items, work actions and the
	// workflow records they own.
	`repository-monitors(/|$)`,
	`security(/|$)`,
	`scan-ingestion(/|$)`,
	`concurrency/a_work_action_completed_while_it_is_parked_for_retry_stays_completed$`,
	// Outbox projections: persistence, claim bounds, the delivery protocol
	// and the outbox cases of the cross-cutting families.
	`(outbox-persistence|outbox-claim-bounds)(/|$)`,
	`protocols/P3_outbox_projection_delivery$`,
	`timestamps/outbox_projections$`,
	`lost-responses/outbox_records_commit_only_under_the_current_fence$`,
	// Gateway events: admission, dispatch and terminal projection, and the
	// Gateway event cases of the cross-cutting families.
	`gateway-events(/|$)`,
	`timestamps/gateway_events$`,
	`concurrency/(a_renewed_gateway_claim_returns_the_claim_it_renewed|parallel_gateway_claims_lease_each_event_once)$`,
	// The write-catalog cases of the ported writes.
	`(write-envelopes|missing-envelopes|maintenance|durability/restart)/` + portedWrites + `(/|$)`,
	`(write-envelopes|missing-envelopes|maintenance|durability/restart)/` + gatewayEventWrites + `(/|$)`,
}

// portedWrites matches the contract write methods ported so far.
const portedWrites = `(AdvanceWriteWatermark|SaveResult|DeleteResult|SavePromptResultReceipt|SavePlan|DeletePlan|` +
	`SendMessage|ConsumeMessages|DeleteTaskMessages|DeleteParentMessages|RegisterTaskDataFence|ReleaseTaskDataFence|` +
	`RevokeTaskJob|DeleteTaskJobRevocations|SaveArtifact|DeleteArtifacts|` +
	`CreateSession|DeleteSession|AcquireLock|ReleaseLock|IsLocked|AppendMessages|AppendMessagesWithLock|` +
	`UpdateTokenCounts|UpdateTokenCountsWithLock|ReleaseLockWithTokenUsage|AcquireChatTurn|ReleaseChatTurn|` +
	`CommitSessionTurn|EnsureSessionSoulWithLock|ProjectSessionLineage|BindSessionCleanupIdentity|PrepareSessionCleanup|` +
	`CompleteSessionCleanup|AppendExecutionEvent|AppendExecutionEventIfAbsent|AppendExecutionEventWithPlanIfAbsent|` +
	`AppendExecutionEventsIfAbsent|DeleteExecutionEvents|RegisterUsageWork|RegisterUsageTask|RecordUsage|` +
	`LinkUsagePullRequest|RecordUsagePullRequest|PruneUsage|CreateSealedAgentExecutionSnapshot|` +
	`DeleteAgentExecutionSnapshot|DeleteAgentExecutionSnapshots|SaveSealedNativeSession|StageSealedNativeSessionImport|` +
	`CreateSessionTurnRecord|CommitSealedSessionTurnFinalization|ActivateSessionTurnProjection|` +
	`EnqueueOutboxProjectionRecord|ClaimOutboxProjectionRecords|CompleteOutboxProjectionRecord|` +
	`UpsertRepositoryMonitor|DeleteRepositoryMonitor|CreateMonitorRun|UpdateMonitorRun|UpsertMonitorItem|` +
	`CreateWorkAction|UpdateWorkAction|CancelWorkActions|MarkWorkActionRetryPending|CreateActionRecord|` +
	`UpdateActionRecord|CreateReviewRecord|CreateReviewPublishRecord|UpdateReviewPublishRecord|CreateCommandEvent|` +
	`UpdateCommandEvent|CreateImplementationJob|UpdateImplementationJob|CreateGitHubMutationRecord|` +
	`UpdateGitHubMutationRecord|CreateRepairJob|UpdateRepairJob|CreateMonitorEvent|` +
	`CreateScanRun|UpdateScanRun|RequestScanRunCancellation|CompleteScanRunCancellation|` +
	`UpsertReviewSlice|UpdateReviewSliceStatus|SaveThreatModel|SaveThreatModelIfVersion|` +
	`UpsertFinding|UpsertObservedFinding|UpdateFindingState|ResolveFindingIfCurrent|MarkFindingDuplicate|` +
	`CreatePatchProposal|UpdatePatchProposal|BindPatchProposalPublicationEvidence|CreateDroppedFinding|` +
	`CommitScanTaskIngestion|CompleteScanTaskIngestion)`

// gatewayEventWrites matches the writes of GatewayEventStore.
const gatewayEventWrites = `(AdmitGatewayEvent|ClaimNextGatewayEvent|RenewGatewayEventClaim|` +
	`FreezeGatewayEventTaskRuntimeAllowedTools|MarkGatewayEventTaskCreated|RetryGatewayEvent|` +
	`DeferGatewayEventProjection|ExpireGatewayEvent|ExpireGatewayEventWithDelivery|` +
	`MarkExpiredGatewayEventDeadLettered|ProjectGatewayTerminal)`

// waiting lists the cases of ported families that set up or check records
// of a family not ported yet, with the family they wait for.
var waiting = []string{
	// Memory consolidation runs: each operation's case checks that a refused
	// operation left none behind.
	`task-data-fences/every_fence-checking_method_refuses_a_stale_fence(/|$)`,
	// Memory proposals: a revoked Job's proposal is refused.
	`task-data-fences/a_revoked_fence_Job_refuses_fenced_operations$`,
	// Connector custody.
	`operation-receipts/removing_custody_answers_a_replay_of_its_sealed_result_with_a_conflict$`,
	// Gateway deliveries: a delivery the controller creates for a pinned
	// event is refused.
	`gateway-events/a_suppressed_terminal_projection_completes_the_event_without_a_delivery$`,
	// Gateway deliveries: each Gateway event write's case observes the
	// event's delivery.
	`(write-envelopes|missing-envelopes|maintenance|durability/restart)/` + gatewayEventWrites + `(/|$)`,
}
