package pgstore_test

import (
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/storagetest"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

var securityEdgeAt = time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)

func securityEdgeStore(t *testing.T) (*pgstore.Store, storagev1.ControllerEpochFence) {
	t.Helper()
	store := newDataset(t)
	fence := storagev1.ControllerEpochFence{
		Name: storagev1.DefaultControllerEpochName, Epoch: 1, HolderID: "security-edge-test",
	}
	_, err := store.AdvanceControllerEpoch(t.Context(), advanceRequest(t, store, fence.Epoch, fence.HolderID))
	require.NoError(t, err)
	return store, fence
}

func securityEdgeRun(t *testing.T, store *pgstore.Store, fence storagev1.ControllerEpochFence) storagev1.ScanRun {
	t.Helper()
	run := storagev1.ScanRun{
		ID: "security-edge-run", Namespace: "tenant-a", RepositoryScan: "repo-a",
		TaskName: "scan-task", Mode: "full", Phase: "running", StartedAt: securityEdgeAt,
	}
	require.NoError(t, store.CreateScanRun(writeContext(t, store, fence, "CreateScanRun"), &run))
	return run
}

func commitSecurityEdgeSteps(
	t *testing.T,
	store *pgstore.Store,
	fence storagev1.ControllerEpochFence,
	run storagev1.ScanRun,
	task string,
	at time.Time,
	steps ...storagev1.ScanIngestionStep,
) {
	t.Helper()
	identity := storagev1.ScanTaskIdentity{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
		TaskName: task, TaskUID: task + "-uid", Stage: "review", SliceID: "slice-1",
	}
	_, err := store.CommitScanTaskIngestion(
		writeContext(t, store, fence, "CommitScanTaskIngestion"),
		storagev1.ScanTaskIngestionCommit{
			Ingestion:   storagev1.ScanTaskIngestion{ScanTaskIdentity: identity, IngestedAt: at},
			ExpectedRun: run, Run: run, At: at, Steps: steps,
		},
	)
	require.NoError(t, err)
}

func securityEdgeFinding(id, validation string) *storagev1.Finding {
	return &storagev1.Finding{
		ID: id, Namespace: "tenant-a", RepositoryScan: "repo-a", ScanRunID: "security-edge-run",
		Fingerprint: id, TargetKey: "target-original", Title: "Finding " + id, Summary: "summary",
		Severity: "high", Confidence: "high", ValidationStatus: validation, State: "open",
		ValidationJSON: `{"checked":true}`,
	}
}

func TestCreateDroppedFindingReceiptReplayRestoresGeneratedFields(t *testing.T) {
	store, fence := securityEdgeStore(t)
	request := storagev1.DroppedFinding{
		Namespace: "tenant-a", RepositoryScan: "repo-a", ScanRunID: "security-edge-run",
		TaskName: "review-task", SliceID: "slice-1", Reason: "invalid evidence", Layer: "validation",
	}
	ctx := storagetest.EnvelopeContext(t.Context(), t, store, fence, "CreateDroppedFinding", &request)
	require.NoError(t, store.CreateDroppedFinding(ctx, &request))
	require.NotEmpty(t, request.ID)
	require.False(t, request.CreatedAt.IsZero())
	want := request

	replay := storagev1.DroppedFinding{
		Namespace: "tenant-a", RepositoryScan: "repo-a", ScanRunID: "security-edge-run",
		TaskName: "review-task", SliceID: "slice-1", Reason: "invalid evidence", Layer: "validation",
	}
	require.NoError(t, store.CreateDroppedFinding(ctx, &replay))
	require.Equal(t, want.ID, replay.ID)
	require.True(t, want.CreatedAt.Equal(replay.CreatedAt))
}

func TestCommitScanTaskIngestionKeepsDistinctDroppedDiagnostics(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	first := &storagev1.DroppedFinding{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
		TaskName: "review-task", SliceID: "slice-a", Reason: "could not validate finding", Layer: "validation",
		SampleJSON: `{"fingerprint":"one"}`,
	}
	second := &storagev1.DroppedFinding{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
		TaskName: "review-task", SliceID: "slice-b", Reason: "could not validate finding", Layer: "dedupe",
		SampleJSON: `{"fingerprint":"two"}`,
	}
	commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt,
		storagev1.ScanIngestionStep{CreateDroppedFinding: first},
		storagev1.ScanIngestionStep{CreateDroppedFinding: second},
	)
	got, _, err := store.ListDroppedFindings(t.Context(), storagev1.DroppedFindingFilter{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.NotEqual(t, got[0].ID, got[1].ID)
}

func TestCommitScanTaskIngestionKeepsIdenticalDroppedDiagnosticsDistinct(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	newDropped := func() *storagev1.DroppedFinding {
		return &storagev1.DroppedFinding{
			Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
			TaskName: "review-task", SliceID: "slice-a", Reason: "invalid evidence", Layer: "validation",
			SampleJSON: `{"fingerprint":"same"}`,
		}
	}
	commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt,
		storagev1.ScanIngestionStep{CreateDroppedFinding: newDropped()},
		storagev1.ScanIngestionStep{CreateDroppedFinding: newDropped()},
	)
	got, _, err := store.ListDroppedFindings(t.Context(), storagev1.DroppedFindingFilter{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.NotEqual(t, got[0].ID, got[1].ID)
}

func TestCommitScanTaskIngestionRejectsTaskUIDReuseAcrossStages(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt)

	identity := storagev1.ScanTaskIdentity{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
		TaskName: "review-task", TaskUID: "review-task-uid", Stage: "threat-model", SliceID: "slice-1",
	}
	_, err := store.CommitScanTaskIngestion(
		writeContext(t, store, fence, "CommitScanTaskIngestion"),
		storagev1.ScanTaskIngestionCommit{
			Ingestion:   storagev1.ScanTaskIngestion{ScanTaskIdentity: identity},
			ExpectedRun: run, Run: run, At: securityEdgeAt,
		},
	)
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

func TestCommitScanTaskIngestionRejectsChangedRunOwnership(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	for name, mutate := range map[string]func(*storagev1.ScanRun){
		"uid":        func(r *storagev1.ScanRun) { r.RepositoryScanUID = "different-uid" },
		"generation": func(r *storagev1.ScanRun) { r.RepositoryScanGeneration++ },
	} {
		t.Run(name, func(t *testing.T) {
			changed := run
			mutate(&changed)
			identity := storagev1.ScanTaskIdentity{
				Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
				TaskName: "review-task", TaskUID: "review-task-uid", Stage: "review", SliceID: "slice-1",
			}
			_, err := store.CommitScanTaskIngestion(
				writeContext(t, store, fence, "CommitScanTaskIngestion"),
				storagev1.ScanTaskIngestionCommit{
					Ingestion:   storagev1.ScanTaskIngestion{ScanTaskIdentity: identity},
					ExpectedRun: run, Run: changed, At: securityEdgeAt,
				},
			)
			require.ErrorIs(t, err, storagev1.ErrValidation)
		})
	}
}

func TestCompleteScanRunCancellationDistinguishesMissingRun(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	wrongOwner := run
	wrongOwner.RepositoryScanUID = "different-uid"
	err := store.RequestScanRunCancellation(
		writeContext(t, store, fence, "RequestScanRunCancellation"), &wrongOwner, "cancel",
	)
	require.ErrorIs(t, err, storagev1.ErrConflict)

	missing := run
	missing.ID = "missing-run"
	err = store.RequestScanRunCancellation(
		writeContext(t, store, fence, "RequestScanRunCancellation"), &missing, "cancel",
	)
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	err = store.CompleteScanRunCancellation(
		writeContext(t, store, fence, "CompleteScanRunCancellation"), &run,
	)
	require.ErrorIs(t, err, storagev1.ErrConflict)

	missing = run
	missing.ID = "missing-run"
	err = store.CompleteScanRunCancellation(
		writeContext(t, store, fence, "CompleteScanRunCancellation"), &missing,
	)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

func TestCommitScanTaskIngestionChecksReadExpectationBeforeDependentWrite(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	slice := &storagev1.ReviewSlice{
		ID: "slice-1", Namespace: run.Namespace, RepositoryScan: run.RepositoryScan,
		Source: "test", Title: "slice", Confidence: "high", Status: "pending", LastScanRunID: run.ID,
	}
	require.NoError(t, store.UpsertReviewSlice(writeContext(t, store, fence, "UpsertReviewSlice"), slice))
	identity := storagev1.ScanTaskIdentity{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
		TaskName: "review-task", TaskUID: "review-task-uid", Stage: "review", SliceID: slice.ID,
	}
	_, err := store.CommitScanTaskIngestion(
		writeContext(t, store, fence, "CommitScanTaskIngestion"),
		storagev1.ScanTaskIngestionCommit{
			Ingestion:   storagev1.ScanTaskIngestion{ScanTaskIdentity: identity},
			ExpectedRun: run, Run: run, At: securityEdgeAt,
			Steps: []storagev1.ScanIngestionStep{
				{
					GetReviewSlice: &storagev1.ReviewSliceKey{
						Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ID: slice.ID,
					},
					Expect: &storagev1.ScanIngestionReadResult{
						ReviewSlice: &storagev1.ReviewSlice{LastScanRunID: "stale-run"},
					},
				},
				{UpdateReviewSliceStatus: &storagev1.ReviewSliceStatusUpdate{
					Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ID: slice.ID,
					LastScanRunID: "stale-run", Status: "reviewed",
				}},
			},
		},
	)
	require.ErrorIs(t, err, storagev1.ErrPreconditionFailed)
}

func TestPreviewScanTaskIngestionAllowsReadExpectationsWithoutComparingThem(t *testing.T) {
	store, fence := securityEdgeStore(t)
	finding := securityEdgeFinding("preview-expectation", "pending")
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), finding))

	results, err := store.PreviewScanTaskIngestion(t.Context(), storagev1.ScanIngestionPreview{
		Namespace: finding.Namespace, RepositoryScan: finding.RepositoryScan, At: securityEdgeAt,
		Steps: []storagev1.ScanIngestionStep{{
			GetFinding: &storagev1.FindingKey{Namespace: finding.Namespace, ID: finding.ID},
			Expect: &storagev1.ScanIngestionReadResult{
				Finding: &storagev1.Finding{ValidationStatus: "stale"},
			},
		}},
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, "pending", results[0].Finding.ValidationStatus)
}

func TestIngestionRejectsReviewSliceWithoutID(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	identity := storagev1.ScanTaskIdentity{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
		TaskName: "review-task", TaskUID: "review-task-uid", Stage: "review", SliceID: "slice-1",
	}
	_, err := store.CommitScanTaskIngestion(
		writeContext(t, store, fence, "CommitScanTaskIngestion"),
		storagev1.ScanTaskIngestionCommit{
			Ingestion:   storagev1.ScanTaskIngestion{ScanTaskIdentity: identity},
			ExpectedRun: run, Run: run, At: securityEdgeAt,
			Steps: []storagev1.ScanIngestionStep{{UpsertReviewSlice: &storagev1.ReviewSlice{
				Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, Title: "missing ID",
			}}},
		},
	)
	require.ErrorIs(t, err, storagev1.ErrValidation)
}

func TestIngestionDuplicateWriteRejectsFindingsFromAnotherRepositoryScan(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	source := securityEdgeFinding("cross-repo-source", "unvalidated")
	source.RepositoryScan = "repo-b"
	canonical := securityEdgeFinding("cross-repo-canonical", "unvalidated")
	canonical.RepositoryScan = "repo-b"
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), source))
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), canonical))

	_, err := store.CommitScanTaskIngestion(
		writeContext(t, store, fence, "CommitScanTaskIngestion"),
		storagev1.ScanTaskIngestionCommit{
			Ingestion: storagev1.ScanTaskIngestion{ScanTaskIdentity: storagev1.ScanTaskIdentity{
				Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, ScanRunID: run.ID,
				TaskName: "review-task", TaskUID: "review-task-uid", Stage: "review", SliceID: "slice-1",
			}},
			ExpectedRun: run, Run: run, At: securityEdgeAt,
			Steps: []storagev1.ScanIngestionStep{{MarkFindingDuplicate: &storagev1.FindingDuplicate{
				Namespace: run.Namespace, ID: source.ID, CanonicalID: canonical.ID,
			}}},
		},
	)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	for _, id := range []string{source.ID, canonical.ID} {
		got, getErr := store.GetFinding(t.Context(), run.Namespace, id)
		require.NoError(t, getErr)
		require.Empty(t, got.DuplicateOf)
	}
}

func TestUpsertFindingMapsIDReuseToConflict(t *testing.T) {
	store, fence := securityEdgeStore(t)
	original := securityEdgeFinding("reused-id", "pending")
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), original))

	reused := securityEdgeFinding("reused-id", "pending")
	reused.RepositoryScan = "another-repository"
	reused.ScanRunID = "another-run"
	err := store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), reused)
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

func TestIngestionFindingUpsertPreservesStandaloneFindingInvariants(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	original := securityEdgeFinding("finding-1", "validated")
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), original))

	incoming := securityEdgeFinding("finding-1", "error")
	incoming.TargetKey = ""
	incoming.ValidationJSON = `{"checked":false}`
	commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt.Add(time.Minute),
		storagev1.ScanIngestionStep{UpsertObservedFinding: incoming},
	)

	got, err := store.GetFinding(t.Context(), run.Namespace, incoming.ID)
	require.NoError(t, err)
	require.Equal(t, "validated", got.ValidationStatus)
	require.Equal(t, "target-original", got.TargetKey)
	require.Equal(t, `{"checked":true}`, got.ValidationJSON)
}

func TestIngestionAllowsGuardedPoCFailureToCorrectValidatedFinding(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	commit := "0123456789abcdef0123456789abcdef01234567"
	original := securityEdgeFinding("poc-finding", "validated")
	original.CommitSHA = commit
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), original))

	incoming := securityEdgeFinding("poc-finding", "failed")
	incoming.CommitSHA = commit
	incoming.ValidationJSON = `{"verification_class":"poc_failed","reason":"reproduction failed"}`
	commitSecurityEdgeSteps(t, store, fence, run, "poc-review", securityEdgeAt.Add(time.Minute),
		storagev1.ScanIngestionStep{UpsertObservedFinding: incoming},
	)

	got, err := store.GetFinding(t.Context(), run.Namespace, incoming.ID)
	require.NoError(t, err)
	require.Equal(t, "failed", got.ValidationStatus)
	require.Equal(t, incoming.ValidationJSON, got.ValidationJSON)
}

func TestIngestionAcceptsValidationRetriesAndRefreshesEvidence(t *testing.T) {
	for _, tc := range []struct{ oldStatus, newStatus string }{
		{oldStatus: "pending", newStatus: "error"},
		{oldStatus: "failed", newStatus: "pending"},
	} {
		t.Run(tc.oldStatus+"-to-"+tc.newStatus, func(t *testing.T) {
			store, fence := securityEdgeStore(t)
			run := securityEdgeRun(t, store, fence)
			original := securityEdgeFinding("finding-transition", tc.oldStatus)
			original.ValidationJSON = `{"attempt":1}`
			require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), original))

			incoming := securityEdgeFinding("finding-transition", tc.newStatus)
			incoming.ValidationJSON = `{"attempt":2}`
			commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt.Add(time.Minute),
				storagev1.ScanIngestionStep{UpsertObservedFinding: incoming},
			)

			got, err := store.GetFinding(t.Context(), run.Namespace, incoming.ID)
			require.NoError(t, err)
			require.Equal(t, tc.newStatus, got.ValidationStatus)
			require.Equal(t, incoming.ValidationJSON, got.ValidationJSON)
		})
	}
}

func TestIngestionDoesNotDowngradeValidationWithUnvalidatedResult(t *testing.T) {
	for _, status := range []string{"pending", "failed", "skipped"} {
		t.Run(status, func(t *testing.T) {
			store, fence := securityEdgeStore(t)
			run := securityEdgeRun(t, store, fence)
			original := securityEdgeFinding("validation-rank", status)
			original.ValidationJSON = `{"result":"stronger"}`
			require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), original))
			incoming := securityEdgeFinding("validation-rank", "unvalidated")
			incoming.ValidationJSON = `{"result":"unvalidated"}`
			commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt.Add(time.Minute),
				storagev1.ScanIngestionStep{UpsertObservedFinding: incoming},
			)
			got, err := store.GetFinding(t.Context(), run.Namespace, incoming.ID)
			require.NoError(t, err)
			require.Equal(t, status, got.ValidationStatus)
			require.Equal(t, original.ValidationJSON, got.ValidationJSON)
		})
	}
}

func TestIngestionDoesNotResolveFindingWithoutCurrentPRReceipt(t *testing.T) {
	for _, state := range []string{"open", "patch_ready", "pr_open"} {
		t.Run(state, func(t *testing.T) {
			store, fence := securityEdgeStore(t)
			run := securityEdgeRun(t, store, fence)
			original := securityEdgeFinding("state-rank", "unvalidated")
			original.State = state
			number := 42
			original.PRNumber = &number
			require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), original))
			incoming := securityEdgeFinding("state-rank", "unvalidated")
			incoming.State = "resolved"
			commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt.Add(time.Minute),
				storagev1.ScanIngestionStep{UpsertObservedFinding: incoming},
			)
			got, err := store.GetFinding(t.Context(), run.Namespace, incoming.ID)
			require.NoError(t, err)
			require.Equal(t, state, got.State)
		})
	}
}

func TestIngestionAllowsPatchPendingFindingToResetOpen(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	original := securityEdgeFinding("finding-patch-reset", "unvalidated")
	original.State = "patch_pending"
	original.PatchProposalID = "old-proposal"
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), original))

	incoming := securityEdgeFinding("finding-patch-reset", "unvalidated")
	incoming.State = "open"
	commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt.Add(time.Minute),
		storagev1.ScanIngestionStep{UpsertObservedFinding: incoming},
	)

	got, err := store.GetFinding(t.Context(), run.Namespace, incoming.ID)
	require.NoError(t, err)
	require.Equal(t, "open", got.State)
}

func TestIngestionPreservesThreatModelCreationTime(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	created := securityEdgeAt.Add(-24 * time.Hour)
	model := &storagev1.ThreatModel{
		Namespace: run.Namespace, RepositoryScan: run.RepositoryScan, Content: "model", Source: "test",
		CreatedAt: created,
	}
	commitSecurityEdgeSteps(t, store, fence, run, "threat-model", securityEdgeAt,
		storagev1.ScanIngestionStep{SaveThreatModel: model},
	)
	got, err := store.GetLatestThreatModel(t.Context(), run.Namespace, run.RepositoryScan)
	require.NoError(t, err)
	require.True(t, created.Equal(got.CreatedAt))
}

func TestIngestionDuplicateWriteReparentsAliasesAndCarriesDecision(t *testing.T) {
	store, fence := securityEdgeStore(t)
	run := securityEdgeRun(t, store, fence)
	canonical := securityEdgeFinding("canonical", "unvalidated")
	source := securityEdgeFinding("source", "unvalidated")
	child := securityEdgeFinding("child", "unvalidated")
	for _, finding := range []*storagev1.Finding{canonical, source, child} {
		require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), finding))
	}
	require.NoError(
		t,
		store.UpdateFindingState(writeContext(t, store, fence, "UpdateFindingState"), run.Namespace, source.ID, "dismissed"),
	)
	require.NoError(
		t,
		store.MarkFindingDuplicate(writeContext(t, store, fence, "MarkFindingDuplicate"), run.Namespace, child.ID, source.ID),
	)

	commitSecurityEdgeSteps(t, store, fence, run, "review-task", securityEdgeAt.Add(time.Minute),
		storagev1.ScanIngestionStep{MarkFindingDuplicate: &storagev1.FindingDuplicate{
			Namespace: run.Namespace, ID: source.ID, CanonicalID: canonical.ID,
		}},
	)

	gotCanonical, err := store.GetFinding(t.Context(), run.Namespace, canonical.ID)
	require.NoError(t, err)
	require.Equal(t, "dismissed", gotCanonical.State)
	gotSource, err := store.GetFinding(t.Context(), run.Namespace, source.ID)
	require.NoError(t, err)
	require.Equal(t, canonical.ID, gotSource.DuplicateOf)
	gotChild, err := store.GetFinding(t.Context(), run.Namespace, child.ID)
	require.NoError(t, err)
	require.Equal(t, canonical.ID, gotChild.DuplicateOf)
}

func TestSecurityRecordIDsAreNamespaceScoped(t *testing.T) {
	store, fence := securityEdgeStore(t)
	firstRun := securityEdgeRun(t, store, fence)
	secondRun := firstRun
	secondRun.Namespace = "tenant-b"
	secondRun.RepositoryScan = "repo-b"
	require.NoError(t, store.CreateScanRun(writeContext(t, store, fence, "CreateScanRun"), &secondRun))
	gotRun, err := store.GetScanRun(t.Context(), secondRun.Namespace, secondRun.ID)
	require.NoError(t, err)
	require.Equal(t, secondRun.RepositoryScan, gotRun.RepositoryScan)

	firstFinding := securityEdgeFinding("same-id", "unvalidated")
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), firstFinding))
	secondFinding := securityEdgeFinding("same-id", "unvalidated")
	secondFinding.Namespace = secondRun.Namespace
	secondFinding.RepositoryScan = secondRun.RepositoryScan
	require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), secondFinding))
	gotFinding, err := store.GetFinding(t.Context(), secondRun.Namespace, secondFinding.ID)
	require.NoError(t, err)
	require.Equal(t, secondRun.RepositoryScan, gotFinding.RepositoryScan)

	for _, namespace := range []string{firstRun.Namespace, secondRun.Namespace} {
		dropped := &storagev1.DroppedFinding{
			ID: "same-dropped-id", Namespace: namespace, RepositoryScan: "repo-" + namespace,
			ScanRunID: "security-edge-run", TaskName: "review", Reason: "diagnostic",
		}
		require.NoError(t, store.CreateDroppedFinding(writeContext(t, store, fence, "CreateDroppedFinding"), dropped))
	}
	for _, namespace := range []string{firstRun.Namespace, secondRun.Namespace} {
		items, _, err := store.ListDroppedFindings(t.Context(), storagev1.DroppedFindingFilter{Namespace: namespace})
		require.NoError(t, err)
		require.Len(t, items, 1)
		require.Equal(t, "same-dropped-id", items[0].ID)
	}

	for _, namespace := range []string{firstRun.Namespace, secondRun.Namespace} {
		proposal := &storagev1.PatchProposal{
			ID: "same-proposal-id", Namespace: namespace, RepositoryScan: "repo-" + namespace,
			FindingID: "same-id", TaskName: "patch", Branch: "fix", Status: "pending",
		}
		require.NoError(t, store.CreatePatchProposal(writeContext(t, store, fence, "CreatePatchProposal"), proposal))
		proposals, err := store.ListPatchProposals(t.Context(), namespace, "same-id")
		require.NoError(t, err)
		require.Len(t, proposals, 1)
	}
}

func TestReviewSliceUpsertReturnsPersistedCreationTime(t *testing.T) {
	store, fence := securityEdgeStore(t)
	slice := &storagev1.ReviewSlice{
		ID: "slice-1", Namespace: "tenant-a", RepositoryScan: "repo-a", Title: "API surface",
	}
	require.NoError(t, store.UpsertReviewSlice(writeContext(t, store, fence, "UpsertReviewSlice"), slice))
	createdAt := slice.CreatedAt

	updated := &storagev1.ReviewSlice{
		ID: slice.ID, Namespace: slice.Namespace, RepositoryScan: slice.RepositoryScan,
		Title: "Updated API surface",
	}
	require.NoError(t, store.UpsertReviewSlice(writeContext(t, store, fence, "UpsertReviewSlice"), updated))
	require.True(t, createdAt.Equal(updated.CreatedAt), "upsert must return the original persisted creation time")
}

func TestDroppedFindingReasonContainsTreatsPatternCharactersLiterally(t *testing.T) {
	store, fence := securityEdgeStore(t)
	for i, reason := range []string{"100% done", "1000 done", "under_score", "underscore"} {
		dropped := &storagev1.DroppedFinding{
			Namespace: "tenant-a", RepositoryScan: "repo-a", ScanRunID: "run",
			TaskName: "task", Reason: reason, CreatedAt: securityEdgeAt.Add(time.Duration(i) * time.Second),
		}
		require.NoError(t, store.CreateDroppedFinding(writeContext(t, store, fence, "CreateDroppedFinding"), dropped))
	}
	percent, _, err := store.ListDroppedFindings(
		t.Context(),
		storagev1.DroppedFindingFilter{Namespace: "tenant-a", ReasonContains: "%"},
	)
	require.NoError(t, err)
	require.Len(t, percent, 1)
	require.Equal(t, "100% done", percent[0].Reason)
	underscore, _, err := store.ListDroppedFindings(
		t.Context(),
		storagev1.DroppedFindingFilter{Namespace: "tenant-a", ReasonContains: "_"},
	)
	require.NoError(t, err)
	require.Len(t, underscore, 1)
	require.Equal(t, "under_score", underscore[0].Reason)
}

func TestFindingAliasCorruption(t *testing.T) {
	storagetest.RunFindingAliasCorruption(t, func(
		t *testing.T, namespace string, links []storagetest.FindingAliasLink,
	) storagev1.StateProvider {
		store, fence := securityEdgeStore(t)
		for _, link := range links {
			finding := securityEdgeFinding(link.ID, "unvalidated")
			finding.Namespace, finding.RepositoryScan = namespace, link.RepositoryScan
			require.NoError(t, store.UpsertFinding(writeContext(t, store, fence, "UpsertFinding"), finding))
			execSQL(t, store, `UPDATE security_findings SET duplicate_of = $3 WHERE namespace = $1 AND id = $2`,
				namespace, link.ID, link.DuplicateOf)
		}
		return store
	})
}
