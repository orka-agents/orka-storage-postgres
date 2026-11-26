package pgstore_test

import (
	"strings"
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

// Saving a prompt result receipt reads back only one that already existed,
// to compare it; a receipt the insert stored is not sent back.
func TestSavingANewPromptResultReceiptDoesNotReadItBack(t *testing.T) {
	log := &queryLog{}
	store := newDataset(t, log.trace)
	epoch := advance(t, store)
	receipt := storagev1.PromptResultReceipt{
		AttemptID: "attempt-1", Namespace: namespace, TaskName: taskName,
		OperationID: "operation-1", OperationDigest: "sha256:" + strings.Repeat("ab", 32),
		Data: []byte("result"),
	}
	save := func() error {
		ctx := writeContext(t, store, epoch, "SavePromptResultReceipt")
		log.take("")
		return store.SavePromptResultReceipt(ctx, receipt)
	}

	require.NoError(t, save())
	require.Empty(t, log.take("FROM prompt_result_receipts"), "the new receipt was read back")

	require.NoError(t, save())
	require.Len(t, log.take("FROM prompt_result_receipts"), 1, "the existing receipt is compared")

	receipt.Data = []byte("other")
	require.ErrorIs(t, save(), storagev1.ErrDuplicateMismatch)
}
