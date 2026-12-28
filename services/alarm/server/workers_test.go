package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

func TestWorkBatches(t *testing.T) {
	items := []biz.Work{
		{TenantID: "a", Kind: biz.TimerWork},
		{TenantID: "b", Kind: biz.TimerWork},
		{TenantID: "c", Kind: biz.TrackReceipt},
		{TenantID: "a", Kind: biz.TimerWork},
		{TenantID: "a", Kind: biz.TimerWork},
	}
	output := workBatches(items, 2)
	require.Equal(t, [][]biz.Work{{items[0], items[3]}, {items[1]}, {items[2]}, {items[4]}}, output)
}
