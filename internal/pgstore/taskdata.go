package pgstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// guardMode says whether a fence check holds the namespace guard rows.
type guardMode bool

const (
	// readGuards checks a fence from the transaction's snapshot. Reads use
	// it: a read that starts after a cleanup returns sees the cleanup.
	readGuards guardMode = false
	// lockGuards also holds each namespace's guard row FOR SHARE until the
	// transaction ends. Writes use it, so a cleanup, Job revocation or
	// released registration waits for them, and a write that read the
	// state before such a change fails with a serialization failure and
	// runs again.
	lockGuards guardMode = true
)

// taskDataFenceFrom returns the Task data fence ctx carries, if any.
func taskDataFenceFrom(ctx context.Context) (storagev1.TaskDataFence, bool) {
	return storagev1.TaskDataFenceFrom(ctx)
}

// checkContextFence checks the Task data fence ctx carries, if any, before
// a fence-checking method's own reads and writes.
func checkContextFence(ctx context.Context, tx pgx.Tx, mode guardMode) error {
	fence, ok := taskDataFenceFrom(ctx)
	if !ok {
		return nil
	}
	return checkTaskDataFence(ctx, tx, fence, mode)
}

// checkTaskDataFence returns nil while fence is current and none of its Jobs
// is revoked: ErrTaskDataCleanupChanged for a stale generation and
// ErrTaskJobRevoked for a revoked Job.
func checkTaskDataFence(ctx context.Context, tx pgx.Tx, fence storagev1.TaskDataFence, mode guardMode) error {
	if err := validateTaskDataScope(fence.Namespace, fence.TaskName, false); err != nil {
		return err
	}
	if mode == lockGuards {
		namespaces := []string{fence.Namespace}
		for _, job := range fence.Jobs {
			namespaces = append(namespaces, job.Namespace)
		}
		slices.Sort(namespaces)
		for _, namespace := range slices.Compact(namespaces) {
			if err := lockTaskDataNamespace(ctx, tx, namespace); err != nil {
				return err
			}
		}
	}
	current, err := taskDataGeneration(ctx, tx, fence.Namespace, fence.TaskName)
	if err != nil {
		return err
	}
	if current != fence.Generation {
		return storagev1.ErrTaskDataCleanupChanged
	}
	for _, identity := range fence.Jobs {
		if err := checkTaskJobAuthority(ctx, tx, identity); err != nil {
			return err
		}
	}
	return nil
}

// lockTaskDataNamespace holds the guard row of namespace FOR SHARE, creating
// it at generation 0 first when it is missing. A guard row that changed
// after the transaction's snapshot fails the transaction with a
// serialization failure.
func lockTaskDataNamespace(ctx context.Context, tx pgx.Tx, namespace string) error {
	if _, err := tx.Exec(ctx, `INSERT INTO task_data_namespaces (namespace) VALUES ($1) ON CONFLICT DO NOTHING`,
		namespace); err != nil {
		return fmt.Errorf("create the task data guard of namespace %q: %w", namespace, err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM task_data_namespaces WHERE namespace = $1 FOR SHARE`, namespace); err != nil {
		return fmt.Errorf("hold the task data guard of namespace %q: %w", namespace, err)
	}
	return nil
}

// taskDataGeneration returns the cleanup generation of a Task, or of the
// namespace for an empty taskName. A Task without a registration has its
// namespace's generation, so reclaiming and recreating a Task cannot repeat
// an old generation.
func taskDataGeneration(ctx context.Context, tx pgx.Tx, namespace, taskName string) (int64, error) {
	var generation int64
	err := tx.QueryRow(ctx, `SELECT coalesce(
		(SELECT generation FROM task_data_tasks WHERE namespace = $1 AND task_name = $2),
		(SELECT generation FROM task_data_namespaces WHERE namespace = $1), 0)`,
		namespace, taskName,
	).Scan(&generation)
	if err != nil {
		return 0, fmt.Errorf("read the task data generation: %w", err)
	}
	return generation, nil
}

// advanceTaskDataCleanup advances the cleanup generation of namespace, and
// moves each named Task to it, in the transaction that deletes their data.
func advanceTaskDataCleanup(ctx context.Context, tx pgx.Tx, namespace string, taskNames ...string) error {
	var generation int64
	if err := tx.QueryRow(ctx, `INSERT INTO task_data_namespaces (namespace, generation) VALUES ($1, 1)
		ON CONFLICT (namespace) DO UPDATE SET generation = task_data_namespaces.generation + 1
		RETURNING generation`, namespace).Scan(&generation); err != nil {
		return fmt.Errorf("advance the task data generation of namespace %q: %w", namespace, err)
	}
	for _, taskName := range taskNames {
		if taskName == "" {
			continue
		}
		if _, err := tx.Exec(ctx, `INSERT INTO task_data_tasks (namespace, task_name, generation) VALUES ($1, $2, $3)
			ON CONFLICT (namespace, task_name) DO UPDATE SET generation = EXCLUDED.generation`,
			namespace, taskName, generation); err != nil {
			return fmt.Errorf("advance the task data generation of Task %q: %w", taskName, err)
		}
	}
	return nil
}

// reviseTaskDataNamespace records a change that can invalidate fences in
// namespace without a new cleanup generation: a Job revocation or a released
// registration.
func reviseTaskDataNamespace(ctx context.Context, tx pgx.Tx, namespace string) error {
	if _, err := tx.Exec(ctx, `INSERT INTO task_data_namespaces (namespace, revision) VALUES ($1, 1)
		ON CONFLICT (namespace) DO UPDATE SET revision = task_data_namespaces.revision + 1`, namespace); err != nil {
		return fmt.Errorf("update the task data guard of namespace %q: %w", namespace, err)
	}
	return nil
}

// deleteTaskData runs a cleanup statement after advancing the cleanup
// generation of namespace and taskName.
func deleteTaskData(ctx context.Context, tx pgx.Tx, namespace, taskName, statement string, args ...any) error {
	if err := advanceTaskDataCleanup(ctx, tx, namespace, taskName); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, statement, args...); err != nil {
		return fmt.Errorf("delete task data: %w", err)
	}
	return nil
}

func validateTaskDataScope(namespace, taskName string, requireTask bool) error {
	if strings.TrimSpace(namespace) == "" {
		return storagev1.ValidationErrorf("task data fence requires a namespace")
	}
	if requireTask && strings.TrimSpace(taskName) == "" {
		return storagev1.ValidationErrorf("task data registration requires a Task name")
	}
	return nil
}

// ResolveTaskDataFence implements storagev1.TaskDataFenceStore.
func (s *Store) ResolveTaskDataFence(
	ctx context.Context, namespace, taskName string,
) (storagev1.TaskDataFence, bool, error) {
	if err := validateTaskDataScope(namespace, taskName, false); err != nil {
		return storagev1.TaskDataFence{}, false, err
	}
	fence := storagev1.TaskDataFence{Namespace: namespace, TaskName: taskName}
	var registered bool
	err := s.read(ctx, "ResolveTaskDataFence", func(ctx context.Context, tx pgx.Tx) error {
		registered = false
		if taskName != "" {
			err := tx.QueryRow(ctx, `SELECT generation FROM task_data_tasks WHERE namespace = $1 AND task_name = $2`,
				namespace, taskName).Scan(&fence.Generation)
			if err == nil {
				registered = true
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("read the task data registration: %w", err)
			}
		}
		var err error
		fence.Generation, err = taskDataGeneration(ctx, tx, namespace, "")
		return err
	})
	if err != nil {
		return storagev1.TaskDataFence{}, false, err
	}
	return fence, registered, nil
}

// registeredFence is the result of RegisterTaskDataFence its receipt keeps.
type registeredFence struct {
	Fence   storagev1.TaskDataFence
	Created bool
}

// RegisterTaskDataFence implements storagev1.TaskDataFenceStore.
func (s *Store) RegisterTaskDataFence(
	ctx context.Context, namespace, taskName string,
) (storagev1.TaskDataFence, bool, error) {
	result, err := writeOperation(ctx, s, "RegisterTaskDataFence", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (registeredFence, error) {
			if err := validateTaskDataScope(namespace, taskName, true); err != nil {
				return registeredFence{}, err
			}
			fence := storagev1.TaskDataFence{Namespace: namespace, TaskName: taskName}
			err := tx.QueryRow(ctx, `INSERT INTO task_data_tasks (namespace, task_name, generation)
				VALUES ($1, $2, coalesce((SELECT generation FROM task_data_namespaces WHERE namespace = $1), 0))
				ON CONFLICT (namespace, task_name) DO NOTHING RETURNING generation`,
				namespace, taskName).Scan(&fence.Generation)
			if errors.Is(err, pgx.ErrNoRows) {
				fence.Generation, err = taskDataGeneration(ctx, tx, namespace, taskName)
				return registeredFence{Fence: fence}, err
			}
			if err != nil {
				return registeredFence{}, fmt.Errorf("register the task data fence: %w", err)
			}
			return registeredFence{Fence: fence, Created: true}, nil
		})
	if err != nil {
		return storagev1.TaskDataFence{}, false, err
	}
	return result.Fence, result.Created, nil
}

// ReleaseTaskDataFence implements storagev1.TaskDataFenceStore. Removing a
// registration moves the Task back to its namespace's generation, so it
// updates the namespace guard.
func (s *Store) ReleaseTaskDataFence(ctx context.Context, fence storagev1.TaskDataFence) error {
	_, err := writeOperation(ctx, s, "ReleaseTaskDataFence", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := validateTaskDataScope(fence.Namespace, fence.TaskName, true); err != nil {
				return noResult{}, err
			}
			tag, err := tx.Exec(ctx, `DELETE FROM task_data_tasks WHERE namespace = $1 AND task_name = $2 AND generation = $3`,
				fence.Namespace, fence.TaskName, fence.Generation)
			if err != nil {
				return noResult{}, fmt.Errorf("release the task data fence: %w", err)
			}
			if tag.RowsAffected() == 0 {
				return noResult{}, nil
			}
			return noResult{}, reviseTaskDataNamespace(ctx, tx, fence.Namespace)
		})
	return err
}

// CheckTaskDataFence implements storagev1.TaskDataFenceStore. It reads the
// generation and every Job revocation from one snapshot.
func (s *Store) CheckTaskDataFence(ctx context.Context, fence storagev1.TaskDataFence) error {
	return s.read(ctx, "CheckTaskDataFence", func(ctx context.Context, tx pgx.Tx) error {
		return checkTaskDataFence(ctx, tx, fence, readGuards)
	})
}

func validateTaskJobIdentity(identity storagev1.TaskJobIdentity) error {
	if identity.Namespace == "" || identity.TaskUID == "" || identity.JobUID == "" {
		return storagev1.ValidationErrorf("task Job identity is incomplete")
	}
	return nil
}

// RevokeTaskJob implements storagev1.TaskJobAuthorityStore. A revocation
// updates the namespace guard, so no write fenced by the Job commits after
// it returns.
func (s *Store) RevokeTaskJob(ctx context.Context, identity storagev1.TaskJobIdentity) error {
	_, err := writeOperation(ctx, s, "RevokeTaskJob", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := validateTaskJobIdentity(identity); err != nil {
				return noResult{}, err
			}
			if err := reviseTaskDataNamespace(ctx, tx, identity.Namespace); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO task_job_revocations (namespace, task_uid, job_uid) VALUES ($1, $2, $3)
				ON CONFLICT DO NOTHING`, identity.Namespace, identity.TaskUID, identity.JobUID); err != nil {
				return noResult{}, fmt.Errorf("revoke the task Job: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// DeleteTaskJobRevocations implements storagev1.TaskJobAuthorityStore: the
// finalizer's last step. A new namespace generation replaces the removed
// Task registration, so authorization in flight cannot reuse the old one.
func (s *Store) DeleteTaskJobRevocations(ctx context.Context, namespace, taskName, taskUID string) error {
	_, err := writeOperation(ctx, s, "DeleteTaskJobRevocations", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if namespace == "" || taskName == "" || taskUID == "" {
				return noResult{}, storagev1.ValidationErrorf("task identity is incomplete")
			}
			if err := advanceTaskDataCleanup(ctx, tx, namespace); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM task_job_revocations WHERE namespace = $1 AND task_uid = $2`,
				namespace, taskUID); err != nil {
				return noResult{}, fmt.Errorf("delete task Job revocations: %w", err)
			}
			if _, err := tx.Exec(ctx, `DELETE FROM task_data_tasks WHERE namespace = $1 AND task_name = $2`,
				namespace, taskName); err != nil {
				return noResult{}, fmt.Errorf("delete the task data registration: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

// CheckTaskJobAuthority implements storagev1.TaskJobAuthorityStore. It checks
// the Task data fence ctx carries first.
func (s *Store) CheckTaskJobAuthority(ctx context.Context, identity storagev1.TaskJobIdentity) error {
	return s.read(ctx, "CheckTaskJobAuthority", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		return checkTaskJobAuthority(ctx, tx, identity)
	})
}

func checkTaskJobAuthority(ctx context.Context, tx pgx.Tx, identity storagev1.TaskJobIdentity) error {
	if err := validateTaskJobIdentity(identity); err != nil {
		return err
	}
	var revoked bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM task_job_revocations
		WHERE namespace = $1 AND task_uid = $2 AND job_uid = $3)`,
		identity.Namespace, identity.TaskUID, identity.JobUID).Scan(&revoked); err != nil {
		return fmt.Errorf("read task Job revocations: %w", err)
	}
	if revoked {
		return storagev1.ErrTaskJobRevoked
	}
	return nil
}
