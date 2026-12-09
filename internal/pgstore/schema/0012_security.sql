-- Security scan state is kept in the dataset alongside Task state.  The
-- RepositoryScan and Task Kubernetes objects remain authoritative for live
-- identity; these records are the durable run/history projections.
CREATE TABLE security_scan_runs (
    admission_seq bigserial NOT NULL UNIQUE,
    id text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    repository_scan text COLLATE "C" NOT NULL,
    task_name text COLLATE "C" NOT NULL DEFAULT '',
    mode text COLLATE "C" NOT NULL DEFAULT '',
    phase text COLLATE "C" NOT NULL,
    base_commit text COLLATE "C" NOT NULL DEFAULT '',
    head_commit text COLLATE "C" NOT NULL DEFAULT '',
    commit_count integer NOT NULL DEFAULT 0,
    slice_count integer NOT NULL DEFAULT 0,
    reviewed_slice_count integer NOT NULL DEFAULT 0,
    skipped_slice_count integer NOT NULL DEFAULT 0,
    accepted_findings integer NOT NULL DEFAULT 0,
    dropped_findings integer NOT NULL DEFAULT 0,
    summary text COLLATE "C" NOT NULL DEFAULT '',
    error_message text COLLATE "C" NOT NULL DEFAULT '',
    started_at orka_time NOT NULL,
    completed_at orka_time,
    repository_scan_uid text COLLATE "C" NOT NULL DEFAULT '',
    repository_scan_generation bigint NOT NULL DEFAULT 0,
    cancellation_version bigint NOT NULL DEFAULT 0,
    cancellation_pending boolean NOT NULL DEFAULT false,
    scanner_policy_version text COLLATE "C" NOT NULL DEFAULT '',
    policy_digest text COLLATE "C" NOT NULL DEFAULT '',
    idempotency_key text COLLATE "C" NOT NULL DEFAULT '',
    PRIMARY KEY (namespace, id)
);
CREATE INDEX security_scan_runs_repo ON security_scan_runs
    (namespace, repository_scan, admission_seq DESC);
CREATE UNIQUE INDEX security_scan_runs_one_active ON security_scan_runs
    (namespace, repository_scan) WHERE phase IN ('pending', 'running');
CREATE INDEX security_scan_runs_cancellation ON security_scan_runs
    (namespace, repository_scan) WHERE cancellation_pending;

CREATE TABLE security_scan_task_ingestions (
    namespace text COLLATE "C" NOT NULL,
    repository_scan text COLLATE "C" NOT NULL,
    scan_run_id text COLLATE "C" NOT NULL,
    task_name text COLLATE "C" NOT NULL,
    task_uid text COLLATE "C" NOT NULL,
    stage text COLLATE "C" NOT NULL,
    slice_id text COLLATE "C" NOT NULL DEFAULT '',
    finding_ids_json text COLLATE "C" NOT NULL DEFAULT '[]',
    dropped_findings_json text COLLATE "C" NOT NULL DEFAULT '',
    completed boolean NOT NULL DEFAULT false,
    ingested_at orka_time NOT NULL,
    PRIMARY KEY (namespace, scan_run_id, task_name, task_uid)
);

CREATE TABLE security_threat_models (
    namespace text COLLATE "C" NOT NULL,
    repository_scan text COLLATE "C" NOT NULL,
    version bigint NOT NULL,
    content text COLLATE "C" NOT NULL,
    source text COLLATE "C" NOT NULL,
    generated_by_scan text COLLATE "C" NOT NULL DEFAULT '',
    created_at orka_time NOT NULL,
    updated_at orka_time NOT NULL,
    PRIMARY KEY (namespace, repository_scan, version)
);

CREATE TABLE security_review_slices (
    id text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    repository_scan text COLLATE "C" NOT NULL,
    source text COLLATE "C" NOT NULL,
    title text COLLATE "C" NOT NULL,
    summary text COLLATE "C" NOT NULL DEFAULT '',
    kind text COLLATE "C" NOT NULL DEFAULT 'unknown',
    confidence text COLLATE "C" NOT NULL DEFAULT 'medium',
    status text COLLATE "C" NOT NULL DEFAULT 'pending',
    entrypoints_json text COLLATE "C" NOT NULL DEFAULT '[]',
    owned_files_json text COLLATE "C" NOT NULL DEFAULT '[]',
    context_files_json text COLLATE "C" NOT NULL DEFAULT '[]',
    tests_json text COLLATE "C" NOT NULL DEFAULT '[]',
    tags_json text COLLATE "C" NOT NULL DEFAULT '[]',
    trust_boundaries_json text COLLATE "C" NOT NULL DEFAULT '[]',
    changed_files_json text COLLATE "C" NOT NULL DEFAULT '[]',
    changed_line_ranges_json text COLLATE "C" NOT NULL DEFAULT '[]',
    review_context_json text COLLATE "C" NOT NULL DEFAULT '',
    review_context_hash text COLLATE "C" NOT NULL DEFAULT '',
    last_scan_run_id text COLLATE "C" NOT NULL DEFAULT '',
    last_reviewed_at orka_time,
    created_at orka_time NOT NULL,
    updated_at orka_time NOT NULL,
    PRIMARY KEY (namespace, repository_scan, id)
);
CREATE INDEX security_review_slices_repo ON security_review_slices
    (namespace, repository_scan, status, updated_at DESC, id);

CREATE TABLE security_findings (
    id text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    repository_scan text COLLATE "C" NOT NULL,
    scan_run_id text COLLATE "C" NOT NULL,
    scan_task_name text COLLATE "C" NOT NULL DEFAULT '',
    slice_id text COLLATE "C" NOT NULL DEFAULT '',
    fingerprint text COLLATE "C" NOT NULL,
    target_key text COLLATE "C" NOT NULL DEFAULT '',
    title text COLLATE "C" NOT NULL,
    category text COLLATE "C" NOT NULL DEFAULT '',
    summary text COLLATE "C" NOT NULL,
    severity text COLLATE "C" NOT NULL,
    confidence text COLLATE "C" NOT NULL,
    triage text COLLATE "C" NOT NULL DEFAULT '',
    validation_status text COLLATE "C" NOT NULL,
    state text COLLATE "C" NOT NULL,
    decision_at orka_time,
    duplicate_of text COLLATE "C" NOT NULL DEFAULT '',
    file_path text COLLATE "C" NOT NULL DEFAULT '',
    line integer NOT NULL DEFAULT 0,
    commit_sha text COLLATE "C" NOT NULL DEFAULT '',
    root_cause text COLLATE "C" NOT NULL DEFAULT '',
    reproduction text COLLATE "C" NOT NULL DEFAULT '',
    remediation text COLLATE "C" NOT NULL DEFAULT '',
    suggested_action text COLLATE "C" NOT NULL DEFAULT '',
    why_tests_do_not_cover text COLLATE "C" NOT NULL DEFAULT '',
    suggested_regression_test text COLLATE "C" NOT NULL DEFAULT '',
    minimum_fix_scope text COLLATE "C" NOT NULL DEFAULT '',
    evidence_json text COLLATE "C" NOT NULL DEFAULT '[]',
    validation_json text COLLATE "C" NOT NULL DEFAULT '',
    patch_proposal_id text COLLATE "C" NOT NULL DEFAULT '',
    pr_number integer,
    pr_url text COLLATE "C" NOT NULL DEFAULT '',
    created_at orka_time NOT NULL,
    updated_at orka_time NOT NULL,
    PRIMARY KEY (namespace, id),
    UNIQUE (namespace, repository_scan, fingerprint)
);
CREATE INDEX security_findings_repo ON security_findings
    (namespace, repository_scan, severity, validation_status, state, updated_at DESC, id);
CREATE INDEX security_findings_slice ON security_findings
    (namespace, repository_scan, slice_id, category, updated_at DESC, id);
CREATE INDEX security_findings_duplicates ON security_findings
    (namespace, repository_scan, duplicate_of, updated_at DESC);

CREATE TABLE security_patch_proposals (
    id text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    repository_scan text COLLATE "C" NOT NULL,
    finding_id text COLLATE "C" NOT NULL,
    task_name text COLLATE "C" NOT NULL,
    branch text COLLATE "C" NOT NULL,
    diff_artifact text COLLATE "C" NOT NULL DEFAULT '',
    summary_artifact text COLLATE "C" NOT NULL DEFAULT '',
    status text COLLATE "C" NOT NULL,
    reason text COLLATE "C" NOT NULL DEFAULT '',
    pr_number integer,
    pr_url text COLLATE "C" NOT NULL DEFAULT '',
    publication_evidence_json text COLLATE "C" NOT NULL DEFAULT '',
    created_at orka_time NOT NULL,
    updated_at orka_time NOT NULL,
    PRIMARY KEY (namespace, id)
);

CREATE TABLE security_dropped_findings (
    id text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    repository_scan text COLLATE "C" NOT NULL,
    scan_run_id text COLLATE "C" NOT NULL,
    task_name text COLLATE "C" NOT NULL,
    slice_id text COLLATE "C" NOT NULL DEFAULT '',
    reason text COLLATE "C" NOT NULL,
    layer text COLLATE "C" NOT NULL DEFAULT '',
    sample_json text COLLATE "C" NOT NULL DEFAULT '',
    created_at orka_time NOT NULL,
    PRIMARY KEY (namespace, id)
);
CREATE INDEX security_dropped_findings_run ON security_dropped_findings
    (namespace, repository_scan, scan_run_id, created_at DESC, id);
CREATE INDEX security_dropped_findings_layer ON security_dropped_findings
    (namespace, repository_scan, layer, created_at DESC, id);
CREATE INDEX security_patch_proposals_finding ON security_patch_proposals
    (namespace, finding_id, created_at DESC, id);
