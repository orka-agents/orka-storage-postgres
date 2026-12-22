package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const findingColumns = `id,namespace,repository_scan,scan_run_id,scan_task_name,slice_id,fingerprint,target_key,
	title,category,summary,severity,confidence,triage,validation_status,state,decision_at,duplicate_of,file_path,line,
	commit_sha,root_cause,reproduction,remediation,suggested_action,why_tests_do_not_cover,suggested_regression_test,
	minimum_fix_scope,evidence_json,validation_json,patch_proposal_id,pr_number,pr_url,created_at,updated_at`

func scanFinding(row rowScanner) (storagev1.Finding, error) {
	var f storagev1.Finding
	var evidence string
	var decisionAt *string
	err := row.Scan(
		&f.ID,
		&f.Namespace,
		&f.RepositoryScan,
		&f.ScanRunID,
		&f.ScanTaskName,
		&f.SliceID,
		&f.Fingerprint,
		&f.TargetKey,
		&f.Title,
		&f.Category,
		&f.Summary,
		&f.Severity,
		&f.Confidence,
		&f.Triage,
		&f.ValidationStatus,
		&f.State,
		&decisionAt,
		&f.DuplicateOf,
		&f.FilePath,
		&f.Line,
		&f.CommitSHA,
		&f.RootCause,
		&f.Reproduction,
		&f.Remediation,
		&f.SuggestedAction,
		&f.WhyTestsDoNotAlreadyCoverThis,
		&f.SuggestedRegressionTest,
		&f.MinimumFixScope,
		&evidence,
		&f.ValidationJSON,
		&f.PatchProposalID,
		&f.PRNumber,
		&f.PRURL,
		timeColumn{&f.CreatedAt},
		timeColumn{&f.UpdatedAt},
	)
	if err != nil {
		return f, err
	}
	if decisionAt != nil {
		f.DecisionAt, err = decodeTime(*decisionAt)
		if err != nil {
			return f, err
		}
	}
	if strings.TrimSpace(evidence) != "" {
		if err := json.Unmarshal([]byte(evidence), &f.Evidence); err != nil {
			return f, fmt.Errorf("decode finding evidence: %w", err)
		}
	}
	return f, nil
}

func userFinalFindingState(state string) bool {
	switch strings.TrimSpace(state) {
	case "dismissed", "suppressed", "false_positive":
		return true
	default:
		return false
	}
}

func hasPoCFailedVerification(validationJSON string) bool {
	var verification struct {
		Class string `json:"verification_class"`
	}
	return json.Unmarshal([]byte(validationJSON), &verification) == nil && verification.Class == "poc_failed"
}

func (s *Store) UpsertFinding(ctx context.Context, finding *storagev1.Finding) error {
	return s.upsertFinding(ctx, finding, false)
}

func (s *Store) UpsertObservedFinding(ctx context.Context, finding *storagev1.Finding) error {
	return s.upsertFinding(ctx, finding, true)
}

func (s *Store) upsertFinding(ctx context.Context, finding *storagev1.Finding, observed bool) error {
	if finding == nil {
		return storagev1.ValidationErrorf("finding is required")
	}
	req := *finding
	stored, err := writeOperation(ctx, s, map[bool]string{true: "UpsertObservedFinding", false: "UpsertFinding"}[observed], nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (storagev1.Finding, error) {
			return upsertFindingTx(ctx, tx, req, now, observed)
		})
	if err == nil {
		*finding = stored
	}
	return err
}

// upsertFindingTx is the single implementation used by standalone writes and
// atomic scan-task ingestion. Keeping both paths on the same SQL preserves
// user decisions, validation results, and controller-owned fields identically.
func upsertFindingTx(
	ctx context.Context,
	tx pgx.Tx,
	req storagev1.Finding,
	now time.Time,
	observed bool,
) (storagev1.Finding, error) {
	if req.ID == "" {
		req.ID = req.Fingerprint
	}
	if req.Namespace == "" || req.RepositoryScan == "" || req.ScanRunID == "" || req.ID == "" || req.Fingerprint == "" {
		return storagev1.Finding{}, storagev1.ValidationErrorf(
			"finding namespace, RepositoryScan, scan run, ID, and fingerprint are required",
		)
	}
	if req.Title == "" || req.Summary == "" || req.Severity == "" || req.Confidence == "" || req.ValidationStatus == "" ||
		req.State == "" {
		return storagev1.Finding{}, storagev1.ValidationErrorf(
			"finding title, summary, severity, confidence, validation status, and state are required",
		)
	}
	if err := validateFindingAlias(ctx, tx, &req); err != nil {
		return storagev1.Finding{}, err
	}
	evidence, err := json.Marshal(req.Evidence)
	if err != nil {
		return storagev1.Finding{}, storagev1.ValidationErrorf("encode finding evidence: %v", err)
	}
	decisionProvided := userFinalFindingState(req.State) && !req.DecisionAt.IsZero()
	pocFailure := req.ValidationStatus == "failed" && hasPoCFailedVerification(req.ValidationJSON)
	if !userFinalFindingState(req.State) {
		req.DecisionAt = time.Time{}
	}
	var times timeArgs
	created := req.CreatedAt
	if created.IsZero() {
		created = now
	}
	createdText, decisionText, updatedText := times.at(created), times.optional(func() *time.Time {
		if decisionProvided {
			return &req.DecisionAt
		}
		return nil
	}()), times.at(now)
	if times.err != nil {
		return storagev1.Finding{}, times.err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO security_findings
				(id,namespace,repository_scan,scan_run_id,scan_task_name,slice_id,fingerprint,target_key,title,category,summary,severity,
				 confidence,triage,validation_status,state,decision_at,duplicate_of,file_path,line,commit_sha,root_cause,reproduction,
				 remediation,suggested_action,why_tests_do_not_cover,suggested_regression_test,minimum_fix_scope,evidence_json,
				 validation_json,patch_proposal_id,pr_number,pr_url,created_at,updated_at)
				VALUES
    ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35)
				ON CONFLICT(namespace,repository_scan,fingerprint) DO UPDATE SET
				scan_run_id=EXCLUDED.scan_run_id,scan_task_name=EXCLUDED.scan_task_name,slice_id=EXCLUDED.slice_id,
				target_key=CASE WHEN EXCLUDED.target_key<>'' THEN EXCLUDED.target_key ELSE security_findings.target_key END,
				title=EXCLUDED.title,category=EXCLUDED.category,summary=EXCLUDED.summary,severity=EXCLUDED.severity,
				confidence=EXCLUDED.confidence,triage=EXCLUDED.triage,
				validation_status=CASE
				 WHEN $36 AND security_findings.state IN ('fixed','resolved') AND EXCLUDED.state='open' THEN EXCLUDED.validation_status
				 WHEN $37 AND security_findings.scan_run_id<>EXCLUDED.scan_run_id AND
    security_findings.validation_status='pending' THEN EXCLUDED.validation_status
				 WHEN $41 AND security_findings.scan_run_id=EXCLUDED.scan_run_id AND
				   security_findings.commit_sha<>'' AND security_findings.commit_sha=EXCLUDED.commit_sha AND
				   security_findings.validation_status='validated' THEN EXCLUDED.validation_status
				 WHEN security_findings.validation_status='validated' AND
    EXCLUDED.validation_status<>'validated' THEN security_findings.validation_status
				 WHEN EXCLUDED.validation_status='error' AND security_findings.validation_status IN
    ('failed','skipped') THEN security_findings.validation_status
				 WHEN security_findings.validation_status='pending' AND EXCLUDED.validation_status='error' THEN EXCLUDED.validation_status
				 WHEN security_findings.validation_status='failed' AND EXCLUDED.validation_status='pending' THEN EXCLUDED.validation_status
				 WHEN security_findings.validation_status='skipped' AND EXCLUDED.validation_status='pending' THEN EXCLUDED.validation_status
				 WHEN CASE security_findings.validation_status WHEN 'validated' THEN 4 WHEN 'failed' THEN 3
				   WHEN 'skipped' THEN 3 WHEN 'pending' THEN 2 WHEN 'error' THEN 1 WHEN 'unvalidated' THEN 0 ELSE 0 END >
				   CASE EXCLUDED.validation_status WHEN 'validated' THEN 4 WHEN 'failed' THEN 3
				   WHEN 'skipped' THEN 3 WHEN 'pending' THEN 2 WHEN 'error' THEN 1 WHEN 'unvalidated' THEN 0 ELSE 0 END
				   THEN security_findings.validation_status
				 ELSE EXCLUDED.validation_status END,
				state=CASE
				 WHEN EXCLUDED.state IN ('dismissed','suppressed','false_positive') AND (security_findings.state
    NOT IN ('dismissed','suppressed','false_positive') OR ($38 AND (security_findings.decision_at IS
    NULL OR EXCLUDED.decision_at>security_findings.decision_at))) THEN EXCLUDED.state
				 WHEN security_findings.state IN ('dismissed','suppressed','false_positive') THEN security_findings.state
				 WHEN security_findings.state IN ('fixed','resolved') AND $39 AND EXCLUDED.state='open' THEN EXCLUDED.state
				 WHEN security_findings.state IN ('fixed','resolved') THEN security_findings.state
				 WHEN security_findings.state IN ('open','patch_pending','patch_ready','pr_open') AND
				   EXCLUDED.state IN ('fixed','resolved') THEN security_findings.state
				 WHEN security_findings.state='pr_open' AND EXCLUDED.state IN ('open','patch_pending','patch_ready') THEN security_findings.state
				 WHEN security_findings.state='patch_ready' AND EXCLUDED.state IN ('open','patch_pending') THEN security_findings.state
				 WHEN security_findings.state='patch_pending' AND EXCLUDED.state='open' THEN EXCLUDED.state
				 WHEN CASE security_findings.state WHEN 'fixed' THEN 5 WHEN 'resolved' THEN 5 WHEN 'pr_open' THEN 4
				   WHEN 'patch_ready' THEN 3 WHEN 'patch_pending' THEN 2 WHEN 'open' THEN 1 ELSE 0 END >
				   CASE EXCLUDED.state WHEN 'fixed' THEN 5 WHEN 'resolved' THEN 5 WHEN 'pr_open' THEN 4
				   WHEN 'patch_ready' THEN 3 WHEN 'patch_pending' THEN 2 WHEN 'open' THEN 1 ELSE 0 END
				   THEN security_findings.state
				 ELSE EXCLUDED.state END,
				decision_at=CASE WHEN EXCLUDED.state IN ('dismissed','suppressed','false_positive') AND
				 (security_findings.state NOT IN ('dismissed','suppressed','false_positive') OR ($40 AND
    (security_findings.decision_at IS NULL OR EXCLUDED.decision_at>security_findings.decision_at))) THEN
    EXCLUDED.decision_at
				 WHEN security_findings.state IN ('dismissed','suppressed','false_positive') THEN security_findings.decision_at ELSE NULL END,
				duplicate_of=CASE WHEN EXCLUDED.duplicate_of<>'' THEN EXCLUDED.duplicate_of ELSE security_findings.duplicate_of END,
				file_path=EXCLUDED.file_path,line=EXCLUDED.line,commit_sha=EXCLUDED.commit_sha,root_cause=EXCLUDED.root_cause,
				reproduction=EXCLUDED.reproduction,remediation=EXCLUDED.remediation,suggested_action=EXCLUDED.suggested_action,
				why_tests_do_not_cover=EXCLUDED.why_tests_do_not_cover,suggested_regression_test=EXCLUDED.suggested_regression_test,
				minimum_fix_scope=EXCLUDED.minimum_fix_scope,evidence_json=EXCLUDED.evidence_json,
				validation_json=CASE
				 WHEN $36 AND security_findings.state IN ('fixed','resolved') AND EXCLUDED.state='open' THEN EXCLUDED.validation_json
				 WHEN $37 AND security_findings.scan_run_id<>EXCLUDED.scan_run_id AND
				   security_findings.validation_status='pending' THEN EXCLUDED.validation_json
				 WHEN $41 AND security_findings.scan_run_id=EXCLUDED.scan_run_id AND
				   security_findings.commit_sha<>'' AND security_findings.commit_sha=EXCLUDED.commit_sha AND
				   security_findings.validation_status='validated' THEN EXCLUDED.validation_json
				 WHEN security_findings.validation_status='validated' AND EXCLUDED.validation_status<>'validated' THEN security_findings.validation_json
				 WHEN EXCLUDED.validation_status='error' AND
				   security_findings.validation_status IN ('failed','skipped') THEN security_findings.validation_json
				 WHEN security_findings.validation_status='pending' AND EXCLUDED.validation_status='error' THEN EXCLUDED.validation_json
				 WHEN security_findings.validation_status='failed' AND EXCLUDED.validation_status='pending' THEN EXCLUDED.validation_json
				 WHEN security_findings.validation_status='skipped' AND EXCLUDED.validation_status='pending' THEN EXCLUDED.validation_json
				 WHEN CASE security_findings.validation_status WHEN 'validated' THEN 4 WHEN 'failed' THEN 3
				   WHEN 'skipped' THEN 3 WHEN 'pending' THEN 2 WHEN 'error' THEN 1 WHEN 'unvalidated' THEN 0 ELSE 0 END >
				   CASE EXCLUDED.validation_status WHEN 'validated' THEN 4 WHEN 'failed' THEN 3
				   WHEN 'skipped' THEN 3 WHEN 'pending' THEN 2 WHEN 'error' THEN 1 WHEN 'unvalidated' THEN 0 ELSE 0 END
				   THEN security_findings.validation_json
				 ELSE EXCLUDED.validation_json END,
				patch_proposal_id=CASE
				 WHEN $39 AND security_findings.state IN ('fixed','resolved') AND EXCLUDED.state='open' THEN EXCLUDED.patch_proposal_id
				 WHEN EXCLUDED.patch_proposal_id<>'' THEN EXCLUDED.patch_proposal_id
				 ELSE security_findings.patch_proposal_id END,
				pr_number=CASE
				 WHEN $39 AND security_findings.state IN ('fixed','resolved') AND EXCLUDED.state='open' THEN EXCLUDED.pr_number
				 ELSE COALESCE(EXCLUDED.pr_number,security_findings.pr_number) END,
				pr_url=CASE
				 WHEN $39 AND security_findings.state IN ('fixed','resolved') AND EXCLUDED.state='open' THEN EXCLUDED.pr_url
				 WHEN EXCLUDED.pr_url<>'' THEN EXCLUDED.pr_url
				 ELSE security_findings.pr_url END,
				updated_at=EXCLUDED.updated_at`,
		req.ID,
		req.Namespace,
		req.RepositoryScan,
		req.ScanRunID,
		req.ScanTaskName,
		req.SliceID,
		req.Fingerprint,
		req.TargetKey,
		req.Title,
		req.Category,
		req.Summary,
		req.Severity,
		req.Confidence,
		req.Triage,
		req.ValidationStatus,
		req.State,
		decisionText,
		req.DuplicateOf,
		req.FilePath,
		req.Line,
		req.CommitSHA,
		req.RootCause,
		req.Reproduction,
		req.Remediation,
		req.SuggestedAction,
		req.WhyTestsDoNotAlreadyCoverThis,
		req.SuggestedRegressionTest,
		req.MinimumFixScope,
		string(evidence),
		req.ValidationJSON,
		req.PatchProposalID,
		req.PRNumber,
		req.PRURL,
		createdText,
		updatedText,
		observed,
		observed,
		decisionProvided,
		observed,
		decisionProvided,
		pocFailure,
	)
	if err != nil {
		if conflict := conflictOnUnique(err, "security finding"); conflict != err {
			return storagev1.Finding{}, conflict
		}
		return storagev1.Finding{}, fmt.Errorf("upsert security finding: %w", err)
	}
	stored := req
	stored.CreatedAt = created.UTC()
	stored.UpdatedAt = now.UTC()
	return stored, nil
}

func (s *Store) GetFinding(ctx context.Context, namespace, id string) (*storagev1.Finding, error) {
	var value storagev1.Finding
	err := s.read(ctx, "GetFinding", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		value, err = scanFinding(
			tx.QueryRow(ctx, `SELECT `+findingColumns+` FROM security_findings WHERE namespace=$1 AND id=$2`, namespace, id),
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return &value, nil
}

func (s *Store) ListFindings(ctx context.Context, f storagev1.FindingFilter) ([]storagev1.Finding, string, error) {
	var values []storagev1.Finding
	var next string
	err := s.read(ctx, "ListFindings", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		values, next, err = listFindingsTx(ctx, tx, f)
		return err
	})
	if err != nil {
		return nil, "", err
	}
	return values, next, nil
}

func (s *Store) GetFindingCounts(ctx context.Context, namespace, repositoryScan string) (storagev1.FindingCounts, error) {
	var c storagev1.FindingCounts
	err := s.read(ctx, "GetFindingCounts", func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT COUNT(*),
		COALESCE(SUM((severity='critical')::int),0),COALESCE(SUM((severity='high')::int),0),
		COALESCE(SUM((severity='medium')::int),0),COALESCE(SUM((severity='low')::int),0)
		FROM security_findings WHERE namespace=$1 AND repository_scan=$2 AND duplicate_of='' AND state IN
    ('open','patch_pending','patch_ready','pr_open')`, namespace, repositoryScan).Scan(&c.Total, &c.Critical, &c.High, &c.Medium, &c.Low)
	})
	return c, err
}

// validateFindingAlias checks an upsert that makes a finding an alias, or
// links it to another finding: its canonical finding is another one of the
// same RepositoryScan that is not an alias itself, and the finding has no
// aliases. A finding that keeps its link, or names none, reads no other.
func validateFindingAlias(ctx context.Context, tx pgx.Tx, f *storagev1.Finding) error {
	if f.DuplicateOf == "" {
		return nil
	}
	id := f.ID
	var storedID, storedLink string
	err := tx.QueryRow(ctx, `SELECT id, duplicate_of FROM security_findings
		WHERE namespace = $1 AND repository_scan = $2 AND fingerprint = $3`,
		f.Namespace, f.RepositoryScan, f.Fingerprint).Scan(&storedID, &storedLink)
	switch {
	case err == nil:
		if f.DuplicateOf == storedLink {
			return nil
		}
		id = storedID
	case !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("read security finding %q: %w", f.Fingerprint, err)
	}
	if strings.TrimSpace(f.DuplicateOf) != f.DuplicateOf {
		return storagev1.ValidationErrorf("canonical finding ID must not contain surrounding whitespace")
	}
	var hasAliases bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM security_findings
		WHERE namespace = $1 AND duplicate_of = $2 AND duplicate_of <> '')`, f.Namespace, id).Scan(&hasAliases); err != nil {
		return fmt.Errorf("read the aliases of security finding %q: %w", id, err)
	}
	if hasAliases {
		return storagev1.ValidationErrorf("finding already has aliases and cannot become an alias via upsert")
	}
	if f.DuplicateOf == id {
		return storagev1.ValidationErrorf("duplicate finding must have a distinct canonical ID")
	}
	var canonicalRepo, canonicalLink string
	err = tx.QueryRow(ctx, `SELECT repository_scan, duplicate_of FROM security_findings WHERE namespace = $1 AND id = $2`,
		f.Namespace, f.DuplicateOf).Scan(&canonicalRepo, &canonicalLink)
	if errors.Is(err, pgx.ErrNoRows) {
		return storagev1.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("read canonical security finding %q: %w", f.DuplicateOf, err)
	}
	if canonicalRepo != f.RepositoryScan || canonicalLink != "" {
		return storagev1.ValidationErrorf("canonical finding must belong to the same RepositoryScan and must not be an alias")
	}
	return nil
}

// UpdateFindingState implements storagev1.SecurityStore. The state of an
// alias is that of the canonical finding its links lead to within its
// RepositoryScan; links that lead to none are ErrConflict.
func (s *Store) UpdateFindingState(ctx context.Context, namespace, id, state string) error {
	_, err := writeOperation(
		ctx,
		s,
		"UpdateFindingState",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			var times timeArgs
			nowText := times.at(now)
			if times.err != nil {
				return noResult{}, times.err
			}
			tag, err := tx.Exec(ctx, `WITH RECURSIVE canonical(id,duplicate_of,repository_scan) AS (
			SELECT id,duplicate_of,repository_scan FROM security_findings WHERE namespace=$1 AND id=$2
			UNION SELECT f.id,f.duplicate_of,f.repository_scan FROM security_findings f
				JOIN canonical p ON f.id=p.duplicate_of AND f.repository_scan=p.repository_scan WHERE f.namespace=$3)
			UPDATE security_findings SET state=$4,decision_at=CASE WHEN $4 IN
    ('dismissed','suppressed','false_positive') THEN $5 ELSE NULL END,updated_at=$5
			WHERE namespace=$6 AND id=(SELECT id FROM canonical WHERE duplicate_of='' LIMIT 1)`, namespace, id, namespace, state, nowText, namespace)
			if err != nil {
				return noResult{}, err
			}
			if tag.RowsAffected() != 0 {
				return noResult{}, nil
			}
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM security_findings WHERE namespace=$1 AND id=$2)`,
				namespace, id).Scan(&exists); err != nil {
				return noResult{}, err
			}
			if !exists {
				return noResult{}, storagev1.ErrNotFound
			}
			return noResult{}, storagev1.ConflictErrorf("finding alias chain has no canonical finding")
		},
	)
	return err
}

func (s *Store) ResolveFindingIfCurrent(ctx context.Context, namespace, id, scanRunID string, prNumber int) (bool, error) {
	return writeOperation(
		ctx,
		s,
		"ResolveFindingIfCurrent",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (bool, error) {
			var times timeArgs
			stamp := times.at(now)
			if times.err != nil {
				return false, times.err
			}
			tag, err := tx.Exec(
				ctx,
				`UPDATE security_findings SET state='resolved',decision_at=NULL,updated_at=$1 WHERE namespace=$2 AND
    id=$3 AND scan_run_id=$4 AND pr_number=$5 AND state='pr_open' AND duplicate_of=''`,
				stamp,
				namespace,
				id,
				scanRunID,
				prNumber,
			)
			return tag.RowsAffected() == 1, err
		},
	)
}

func (s *Store) MarkFindingDuplicate(ctx context.Context, namespace, id, canonicalID string) error {
	if strings.TrimSpace(namespace) == "" || strings.TrimSpace(id) == "" || strings.TrimSpace(canonicalID) == "" ||
		id == canonicalID {
		return storagev1.ValidationErrorf("duplicate finding namespace, ID, and distinct canonical ID are required")
	}
	_, err := writeOperation(
		ctx,
		s,
		"MarkFindingDuplicate",
		nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			if err := markFindingDuplicateTx(ctx, tx, namespace, id, canonicalID, now); err != nil {
				return noResult{}, err
			}
			return noResult{}, nil
		},
	)
	return err
}

func markFindingDuplicateTx(ctx context.Context, tx pgx.Tx, namespace, id, canonicalID string, now time.Time) error {
	if strings.TrimSpace(namespace) == "" || strings.TrimSpace(id) == "" || strings.TrimSpace(canonicalID) == "" ||
		id == canonicalID {
		return storagev1.ValidationErrorf("duplicate finding namespace, ID, and distinct canonical ID are required")
	}
	if strings.TrimSpace(canonicalID) != canonicalID {
		return storagev1.ValidationErrorf("canonical finding ID must not contain surrounding whitespace")
	}
	var sourceRepo, sourceState, canonicalRepo, canonicalDuplicate, canonicalState string
	var sourceDecision, canonicalDecision *string
	if err := tx.QueryRow(
		ctx,
		`SELECT repository_scan,state,decision_at FROM security_findings WHERE namespace=$1 AND id=$2`,
		namespace,
		id,
	).Scan(&sourceRepo, &sourceState, &sourceDecision); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		return err
	}
	if err := tx.QueryRow(ctx, `SELECT repository_scan,duplicate_of,state,decision_at FROM security_findings WHERE namespace=$1 AND
    id=$2`, namespace, canonicalID).Scan(&canonicalRepo, &canonicalDuplicate, &canonicalState, &canonicalDecision); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		return err
	}
	if sourceRepo != canonicalRepo || canonicalDuplicate != "" {
		return storagev1.ValidationErrorf(
			"duplicate and canonical findings must share a RepositoryScan and canonical finding cannot be an alias",
		)
	}
	newer := false
	if sourceDecision != nil {
		sourceTime, err := decodeTime(*sourceDecision)
		if err != nil {
			return err
		}
		if canonicalDecision == nil {
			newer = true
		} else {
			canonicalTime, err := decodeTime(*canonicalDecision)
			if err != nil {
				return err
			}
			newer = sourceTime.After(canonicalTime)
		}
	}
	var times timeArgs
	updated := times.at(now)
	if times.err != nil {
		return times.err
	}
	if userFinalFindingState(sourceState) && (!userFinalFindingState(canonicalState) || newer) {
		if _, err := tx.Exec(
			ctx,
			`UPDATE security_findings SET state=$1,decision_at=$2,updated_at=$3 WHERE namespace=$4 AND id=$5`,
			sourceState,
			sourceDecision,
			updated,
			namespace,
			canonicalID,
		); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `WITH RECURSIVE descendants(id) AS (
		SELECT id FROM security_findings WHERE namespace=$1 AND repository_scan=$2 AND duplicate_of=$3
		UNION SELECT f.id FROM security_findings f JOIN descendants d ON f.duplicate_of=d.id WHERE f.namespace=$4 AND f.repository_scan=$5)
		UPDATE security_findings SET duplicate_of=$6,updated_at=$7 WHERE namespace=$8 AND
    repository_scan=$9 AND id IN (SELECT id FROM descendants)`,
		namespace, sourceRepo, id, namespace, sourceRepo, canonicalID, updated, namespace, sourceRepo); err != nil {
		return err
	}
	_, err := tx.Exec(
		ctx,
		`UPDATE security_findings SET duplicate_of=$1,updated_at=$2 WHERE namespace=$3 AND id=$4`,
		canonicalID,
		updated,
		namespace,
		id,
	)
	return err
}
