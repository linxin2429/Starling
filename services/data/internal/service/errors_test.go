package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

func TestErrorsMatchProto(t *testing.T) {
	t.Parallel()
	catalog := errorx.NewCatalog()
	RegisterMessages(catalog)
	domain := []*errorx.Error{
		biz.ErrDeviceNotFound, biz.ErrPropertyNotFound, biz.ErrAggregationUnsupported,
		biz.ErrQueryRangeExceeded, biz.ErrQueryPointsExceeded, biz.ErrResponseSizeExceeded, biz.ErrMessageTraceNotFound,
		biz.ErrDLQMessageNotFound, biz.ErrDLQMessageNotReplayable, biz.ErrDLQReplayTaskNotFound, biz.ErrDLQReplayTaskFinished,
		biz.ErrExportTaskNotFound,
		biz.ErrExportTaskFinished,
		biz.ErrExportFileUnavailable,
		biz.ErrExportLimitExceeded,
		biz.ErrCoverageIncomplete,
		biz.ErrRosterBudgetExceeded,
		biz.ErrIngestPending,
		biz.ErrRollupPolicyNotFound,
		biz.ErrRollupPolicyExists,
		biz.ErrMessageReplayTaskNotFound,
		biz.ErrMessageReplayTaskFinished,
		biz.ErrMessageReplaySourceEmpty,
		biz.ErrMessageReplayLimitExceeded,
	}
	require.Len(t, englishMessages, len(domain))
	require.Len(t, domain, len(datav1.DataErrorReason_name)-1)
	seen := make(map[string]bool)
	for _, e := range domain {
		require.False(t, seen[e.Reason()])
		seen[e.Reason()] = true
		n, ok := datav1.DataErrorReason_value["DATA_ERROR_REASON_"+e.Reason()]
		require.True(t, ok, e.Reason())
		assert.EqualValues(t, datav1.DataErrorReason(n).Code(), e.Code())
		assert.NotEmpty(t, englishMessages[e.Reason()])
		assert.NotEmpty(t, e.Message())
	}
	err := errorx.From(biz.ErrDLQReplayTaskFinished.WithMetadata("state", "FAILED"))
	assert.Equal(t, "The task has finished (FAILED) and cannot be canceled", catalog.Localize(err, errorx.LangEnUS))
	assert.Equal(t, "任务已结束，不能取消", catalog.Localize(err, errorx.LangZhCN))
}
