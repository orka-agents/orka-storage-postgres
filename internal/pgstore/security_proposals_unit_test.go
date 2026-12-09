package pgstore

import (
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

func TestPublicationSourceRefMustBeThePinnedBaselineSHA(t *testing.T) {
	evidence := &storagev1.PatchPublicationEvidence{
		SourceRef:         "refs/heads/main",
		SourceBaselineSHA: "0123456789abcdef0123456789abcdef01234567",
		TargetRef:         "refs/heads/orka-fix",
		PRIntent: storagev1.PullRequestIntent{
			BaseRef: "refs/heads/main",
			HeadRef: "refs/heads/orka-fix",
		},
	}

	err := validatePublicationRefs(evidence)
	require.ErrorIs(t, err, storagev1.ErrValidation)
}
