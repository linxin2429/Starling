package data

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// TestPublishResultLabels 校验 biz 记录的发布结果与本层预先输出的 iot_product_tsl_publishes_total 标签一致。
func TestPublishResultLabels(t *testing.T) {
	t.Parallel()
	assert.ElementsMatch(t, publishResults, []string{
		biz.PublishResultPublished, biz.PublishResultInvalid, biz.PublishResultIncompatible,
		biz.PublishResultBudgetExceeded, biz.PublishResultWarningsNotAck, biz.PublishResultUnchanged,
		biz.PublishResultConflict, biz.PublishResultQuotaExceeded,
	})
}

func TestVersionColumns(t *testing.T) {
	t.Parallel()
	assert.False(t, slices.Contains(versionSummaryColumns, "content"), "列表与摘要读取不含文档")
	assert.Len(t, versionSummaryColumns, len(versionColumns)-1)
	assert.Contains(t, versionColumns, "content", "派生列清单不修改原清单")
}

func TestClampInt32(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   int
		want int32
	}{
		{"zero", 0, 0},
		{"row_budget", 40959, 40959},
		{"overflow", 1 << 40, 1<<31 - 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, clampInt32(tt.in))
		})
	}
}
