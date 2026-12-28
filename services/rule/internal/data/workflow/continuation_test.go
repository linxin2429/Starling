package workflow

import (
	"testing"

	"github.com/stretchr/testify/require"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestContinuationSurvivesLateResult(t *testing.T) {
	for _, tc := range []struct{ outcome, blocked, want, reason string }{
		{wf.Unknown, "", wf.Unknown, "CONTINUATION_UNKNOWN"},
		{wf.Failed, "", wf.Failed, "CONTINUATION_FAILED"},
		{"", "GRANT_REVOKED", wf.Partial, "GRANT_REVOKED"},
		{"", "ROLLOUT_DISABLED", wf.Partial, "ROLLOUT_DISABLED"},
		{wf.Succeeded, "", wf.Succeeded, ""},
	} {
		v := wf.ExecutionView{Status: wf.Waiting}
		resolveContinuation(&v, "", &wf.Transition{Outcome: tc.outcome, BlockReason: tc.blocked})
		require.Equal(t, wf.Waiting, v.Status)
		require.Equal(t, tc.reason, v.Reason)
		after := wf.ExecutionView{Status: wf.Succeeded}
		resolveContinuation(&after, v.Reason, &wf.Transition{})
		require.Equal(t, tc.want, after.Status)
		require.Equal(t, tc.reason, after.Reason)
	}
}
