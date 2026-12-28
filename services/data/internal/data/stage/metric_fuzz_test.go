package stage

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
)

// FuzzPrivateStage 共享指标解码器只接受可按原统计语义重复编码的单元。
func FuzzPrivateStage(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0xff, 0x10})
	for _, v := range []any{int64(-5), -1.5} {
		var m analytics.Metric
		if err := m.Add(16, v); err != nil {
			f.Fatal(err)
		}
		for _, final := range []bool{false, true} {
			wire, err := encodeMetric(m, final)
			if err != nil {
				f.Fatal(err)
			}
			payload, err := proto.Marshal(&datav1.AggregateStage{
				FormatVersion: 1, Metrics: []*datav1.StagedMetric{wire},
			})
			if err != nil {
				f.Fatal(err)
			}
			f.Add(payload)
		}
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > maxAggregateBytes {
			return
		}
		var stage datav1.AggregateStage
		if err := proto.Unmarshal(raw, &stage); err != nil {
			return
		}
		if state, err := decodeState(&stage); err == nil {
			require.NotEmpty(t, state.Metrics)
			require.LessOrEqual(t, len(state.Metrics), 100)
			for i := range state.Winners {
				require.GreaterOrEqual(t, i, 0)
				require.Less(t, i, len(state.Metrics))
			}
		}
		for _, cell := range stage.Metrics {
			verifyStageCell(t, cell, false)
			verifyStageCell(t, cell, true)
		}
	})
}

func verifyStageCell(t *testing.T, cell *datav1.StagedMetric, final bool) {
	t.Helper()
	value, err := decodeMetric(cell, final)
	if err != nil {
		return
	}
	require.True(t, value.Consistent())
	again, err := encodeMetric(value, final)
	require.NoError(t, err)
	same, err := decodeMetric(again, final)
	require.NoError(t, err)
	require.Equal(t, value, same)
}

func TestRejectMalformedStageMetric(t *testing.T) {
	var m analytics.Metric
	require.NoError(t, m.Add(0, int64(1)))
	valid, err := encodeMetric(m, false)
	require.NoError(t, err)
	for _, bad := range []string{"", "+1", "01", "-0", "1.5", strings.Repeat("0", 45) + "1"} {
		valid.IntegerSum = bad
		_, err = decodeMetric(valid, false)
		require.Error(t, err)
	}
	_, err = decodeMetric(&datav1.StagedMetric{First: &datav1.PropertyValue{}}, false)
	require.Error(t, err)
}
