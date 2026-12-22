package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const teammateHistoryMembership = ` FROM teammate_messages m JOIN teammate_entries e
	ON e.namespace = m.namespace AND e.teammate_uid = m.teammate_uid AND e.entry_id = m.entry_id
	WHERE m.namespace = $1 AND m.teammate_uid = $2 AND (m.message_id = $3 OR (
		e.state = 'Completed' AND e.completed_sequence <= $4 AND e.outcome IN ('Succeeded', 'Failed', 'Interrupted')))`

func validateTeammateHistoryRequest(request storagev1.TeammateTurnRequest) error {
	if request.PageSize < 0 || request.PageSize > teammateMaxPageMessages {
		return storagev1.ValidationErrorf("teammate history page size must be between 1 and %d", teammateMaxPageMessages)
	}
	if request.Outcome != "" || request.SoulDigest != "" || request.CharterDigest != "" || request.LeaseDuration != 0 {
		return storagev1.ValidationErrorf("teammate history accepts only turn metadata and a page")
	}
	if err := storagev1.ValidateControlIdentifier("teammate Task name", request.TaskName); err != nil {
		return err
	}
	if err := storagev1.ValidateControlIdentifier("teammate Task UID", request.TaskUID); err != nil {
		return err
	}
	if err := storagev1.ValidateControlIdentifier("teammate attempt ID", request.AttemptID); err != nil {
		return err
	}
	if request.After == "" {
		return nil
	}
	return storagev1.ValidateControlIdentifier("teammate history cursor", request.After)
}

func (e teammateEntry) requireReadable(
	claim teammateClaimRecord, request storagev1.TeammateTurnRequest, now time.Time,
) error {
	if err := e.matches(request); err != nil {
		return err
	}
	if e.state != teammateEntryRunning {
		return storagev1.ConflictErrorf("teammate turn has no running attempt")
	}
	if claim.state != teammateClaimHeld || claim.stopGeneration != e.stopGeneration {
		return storagev1.ConflictErrorf("teammate turn has been stopped")
	}
	if now.UnixNano() >= e.leaseUntil {
		return storagev1.ConflictErrorf("teammate turn lease expired")
	}
	return nil
}

func (s *Store) readTeammateHistory(ctx context.Context, request storagev1.TeammateTurnRequest) (storagev1.TeammateTurn, error) {
	limit := request.PageSize
	if limit == 0 {
		limit = teammateDefaultPageMessages
	}
	var turn storagev1.TeammateTurn
	err := s.readTeammate(ctx, request.TeammateScope, func(t teammateTx, dataset datasetRecord) error {
		if err := dataset.binding.refuseDetached(); err != nil {
			return err
		}
		if err := requireControllerEpoch(ctx, t.q, request.Fence); err != nil {
			return err
		}
		claim, err := t.claim(ctx)
		if err != nil {
			return err
		}
		if err := claim.matches(request.TeammateScope); err != nil {
			return err
		}
		entry, err := t.entry(ctx, request.EntryID)
		if err != nil {
			return err
		}
		if err := entry.requireReadable(claim, request, t.now); err != nil {
			return err
		}
		turn, err = t.history(ctx, entry, request.After, limit)
		return err
	})
	if err != nil {
		return storagev1.TeammateTurn{}, err
	}
	return turn, nil
}

func (t teammateTx) history(
	ctx context.Context, entry teammateEntry, cursor string, limit int,
) (storagev1.TeammateTurn, error) {
	turn := entry.turn()
	var after int64
	if cursor == "" {
		journal, err := t.journal(ctx, entry)
		if err != nil {
			return storagev1.TeammateTurn{}, err
		}
		if journal != nil {
			turn.Messages = append(turn.Messages, *journal)
		}
	} else {
		err := t.queryRow(ctx, `SELECT m.message_order`+teammateHistoryMembership+` AND m.message_id = $5`,
			entry.inputID, entry.replayBoundary, cursor).Scan(&after)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.TeammateTurn{}, storagev1.ErrTeammateCursorExpired
		}
		if err != nil {
			return storagev1.TeammateTurn{}, fmt.Errorf("read teammate history cursor: %w", err)
		}
	}
	messages, next, err := t.historyPage(ctx, entry, after, limit)
	if err != nil {
		return storagev1.TeammateTurn{}, err
	}
	turn.Messages, turn.Next = append(turn.Messages, messages...), next
	return turn, nil
}

func (t teammateTx) historyPage(
	ctx context.Context, entry teammateEntry, after int64, limit int,
) ([]storagev1.TeammateMessage, string, error) {
	rows, err := t.queryRows(ctx, teammatePageColumns+teammateHistoryMembership+
		` AND m.message_order > $5 ORDER BY m.message_order LIMIT $6) AS candidates
		WHERE preceding_bytes <= $7 ORDER BY message_order`,
		entry.inputID, entry.replayBoundary, after, limit+1, teammateMaxPageBytes)
	if err != nil {
		return nil, "", fmt.Errorf("read teammate history: %w", err)
	}
	page, err := scanTeammatePage(rows, limit)
	return page.Messages, page.Next, err
}
