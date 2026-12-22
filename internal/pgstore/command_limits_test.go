package pgstore_test

import (
	"fmt"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

// commentCommand is a pending command that author left in a comment on pull
// request number.
func commentCommand(id, author string, number int64, at time.Time) *storagev1.CommandEvent {
	return &storagev1.CommandEvent{
		ID: id, MonitorNamespace: namespace, MonitorName: monitorName, Kind: "pull_request", Number: number,
		Source: "github_comment", DedupeKey: id, CommentID: id, Author: author, Command: "review", Intent: "review",
		HeadSHA: "head", Status: "accepted", CreatedAt: at,
	}
}

func TestCommentCommandsHaveLimits(t *testing.T) {
	type command = storagev1.CommandEvent
	processed := func(c *command) *command {
		c.Status = "processed"
		return c
	}
	for name, limit := range map[string]struct {
		taken   int
		command func(i int) *command
		refused *command
		allowed *command
	}{
		"pending of an author, whatever its case": {
			5, func(i int) *command { return commentCommand(fmt.Sprint(i), "Octocat", int64(i), requestTime) },
			commentCommand("next", "octoCAT", 100, requestTime),
			commentCommand("next", "another", 100, requestTime),
		},
		"pending of a monitor": {
			20, func(i int) *command {
				return commentCommand(fmt.Sprint(i), fmt.Sprint("author-", i), int64(i), requestTime.Add(-2*time.Hour))
			},
			commentCommand("next", "author", 100, requestTime),
			func() *command {
				c := commentCommand("next", "author", 100, requestTime)
				c.MonitorName = "another-monitor"
				return c
			}(),
		},
		"an author's within an hour": {
			10, func(i int) *command {
				return processed(commentCommand(fmt.Sprint(i), "author", int64(i), requestTime))
			},
			commentCommand("next", "author", 100, requestTime.Add(time.Hour-time.Second)),
			commentCommand("next", "author", 100, requestTime.Add(time.Hour)),
		},
		"a target's within an hour": {
			20, func(i int) *command {
				return processed(commentCommand(fmt.Sprint(i), fmt.Sprint("author-", i), 7, requestTime))
			},
			commentCommand("next", "author", 7, requestTime),
			commentCommand("next", "author", 8, requestTime),
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newDataset(t)
			epoch := advance(t, store)
			create := func(c *command) error {
				return store.CreateCommandEvent(writeContext(t, store, epoch, "CreateCommandEvent"), c)
			}
			for i := range limit.taken {
				require.NoError(t, create(limit.command(i)))
			}
			require.ErrorIs(t, create(limit.refused), storagev1.ErrCapacity)
			_, err := store.GetCommandEvent(t.Context(), namespace, limit.refused.ID)
			require.ErrorIs(t, err, storagev1.ErrNotFound, "a refused command is not stored")

			require.ErrorIs(t, create(limit.command(0)), storagev1.ErrConflict, "a repeated command is still a duplicate")
			stop := commentCommand("stop", limit.refused.Author, limit.refused.Number, limit.refused.CreatedAt)
			stop.Intent = "stop"
			require.NoError(t, create(stop))
			label := commentCommand("label", limit.refused.Author, limit.refused.Number, limit.refused.CreatedAt)
			label.Source = "github_label"
			require.NoError(t, create(label))
			require.NoError(t, create(limit.allowed))
		})
	}
}

// Commands an author leaves together cannot all take the last place.
func TestConcurrentCommandsKeepTheAuthorsLimit(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for i := range 4 {
		require.NoError(t, store.CreateCommandEvent(writeContext(t, store, epoch, "CreateCommandEvent"),
			commentCommand(fmt.Sprint(i), "author", int64(i), requestTime)))
	}
	const claimants = 6
	results := make([]<-chan error, claimants)
	for i := range claimants {
		ctx := writeContext(t, store, epoch, "CreateCommandEvent")
		command := commentCommand(fmt.Sprint("racing-", i), "author", int64(100+i), requestTime)
		results[i] = inBackground(func() error { return store.CreateCommandEvent(ctx, command) })
	}
	created := 0
	for _, result := range results {
		if err := <-result; err == nil {
			created++
		} else {
			require.ErrorIs(t, err, storagev1.ErrCapacity)
		}
	}
	require.Equal(t, 1, created)
}

// A mutation keeps the provenance it was created with, and an update writes
// it back, on a replay too.
func TestAMutationKeepsItsProvenance(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	record := storagev1.GitHubMutationRecord{ID: "mutation", MonitorNamespace: namespace, MonitorName: monitorName,
		Operation: "comment", Status: "pending", CreatedAt: requestTime, ProvenanceJSON: `{"source":"original"}`}
	require.NoError(t, store.CreateGitHubMutationRecord(writeContext(t, store, epoch, "CreateGitHubMutationRecord"), &record))
	ctx := writeContext(t, store, epoch, "UpdateGitHubMutationRecord")
	for range 2 {
		update := record
		update.Status, update.ProvenanceJSON = "succeeded", `{"source":"forged"}`
		require.NoError(t, store.UpdateGitHubMutationRecord(ctx, &update))
		require.Equal(t, `{"source":"original"}`, update.ProvenanceJSON)
	}
	stored, err := store.GetGitHubMutationRecord(t.Context(), namespace, "mutation")
	require.NoError(t, err)
	require.Equal(t, "succeeded", stored.Status)
	require.Equal(t, `{"source":"original"}`, stored.ProvenanceJSON)
}
