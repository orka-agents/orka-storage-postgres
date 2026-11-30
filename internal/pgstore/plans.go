package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// SavePlan implements storagev1.PlanStore. It keeps the plan's creation
// time across updates and sets the update time from the database clock.
func (s *Store) SavePlan(ctx context.Context, namespace, taskName string, plan *storagev1.PlanState) error {
	if plan == nil {
		return storagev1.ValidationErrorf("plan state is required")
	}
	state := *plan
	_, err := writeOperation(ctx, s, "SavePlan", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return noResult{}, err
			}
			return noResult{}, upsertPlan(ctx, tx, namespace, taskName, state, now)
		})
	return err
}

// upsertPlan stores a Task's plan at now, keeping its creation time across
// updates.
func upsertPlan(ctx context.Context, tx pgx.Tx, namespace, taskName string, state storagev1.PlanState, now time.Time) error {
	stored, err := encodeTime(now)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO plan_states (namespace, task_name, iteration, summary, progress_pct,
			goal_complete, plan_document, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
		ON CONFLICT (namespace, task_name) DO UPDATE SET
			iteration = EXCLUDED.iteration, summary = EXCLUDED.summary, progress_pct = EXCLUDED.progress_pct,
			goal_complete = EXCLUDED.goal_complete, plan_document = EXCLUDED.plan_document,
			updated_at = EXCLUDED.updated_at`,
		namespace, taskName, state.Iteration, state.Summary, state.ProgressPct, state.GoalComplete,
		state.PlanDocument, stored); err != nil {
		return fmt.Errorf("save the plan: %w", err)
	}
	return nil
}

// GetPlan implements storagev1.PlanStore. It checks the Task data fence ctx
// carries first.
func (s *Store) GetPlan(ctx context.Context, namespace, taskName string) (*storagev1.PlanState, error) {
	var plan *storagev1.PlanState
	err := s.read(ctx, "GetPlan", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		p := storagev1.PlanState{}
		var createdAt, updatedAt string
		err := tx.QueryRow(ctx, `SELECT namespace, task_name, iteration, summary, progress_pct, goal_complete,
				plan_document, created_at, updated_at
			FROM plan_states WHERE namespace = $1 AND task_name = $2`, namespace, taskName,
		).Scan(&p.Namespace, &p.TaskName, &p.Iteration, &p.Summary, &p.ProgressPct, &p.GoalComplete,
			&p.PlanDocument, &createdAt, &updatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read the plan: %w", err)
		}
		if p.CreatedAt, err = decodeTime(createdAt); err != nil {
			return err
		}
		if p.UpdatedAt, err = decodeTime(updatedAt); err != nil {
			return err
		}
		plan = &p
		return nil
	})
	if err != nil {
		return nil, err
	}
	return plan, nil
}

// DeletePlan implements storagev1.PlanStore.
func (s *Store) DeletePlan(ctx context.Context, namespace, taskName string) error {
	_, err := writeOperation(ctx, s, "DeletePlan", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			return noResult{}, deleteTaskData(ctx, tx, namespace, taskName,
				`DELETE FROM plan_states WHERE namespace = $1 AND task_name = $2`, namespace, taskName)
		})
	return err
}
