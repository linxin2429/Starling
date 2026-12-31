package server

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq/telemetry"
)

func TestLostStrays(t *testing.T) {
	t.Parallel()
	stray := func(frames ...uint64) []telemetry.Stray {
		out := make([]telemetry.Stray, len(frames))
		for i, n := range frames {
			out[i].Record = telemetry.Record{Reader: telemetry.ReaderLatest, Frame: n}
		}
		return out
	}
	// 每个用例按先后给出两次查询的未决，retained 为消息仍在重试流中的帧。
	for _, tt := range []struct {
		name          string
		first, second []telemetry.Stray
		retained      uint64
		want          []telemetry.Stray
		queries       int
	}{
		{"没有未决", nil, nil, 0, nil, 1},
		{"消息仍在", stray(1), stray(1), 1, nil, 1},
		{"只处理丢失的一条", stray(1, 2), stray(1, 2), 1, stray(2), 2},
		{"核对期间已经关闭", stray(1, 2), stray(2), 0, stray(2), 2},
		{"核对期间新出现的未决留到下一轮", stray(1), stray(1, 3), 0, stray(1), 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			queries := 0
			got, err := lostStrays(func() ([]telemetry.Stray, error) {
				queries++
				if queries == 1 {
					return tt.first, nil
				}
				return tt.second, nil
			}, func(s *telemetry.Stray) (bool, error) { return s.Record.Frame == tt.retained, nil })
			require.NoError(t, err)
			require.Len(t, got, len(tt.want))
			for i := range tt.want {
				require.Equal(t, tt.want[i], got[i])
			}
			require.Equal(t, tt.queries, queries)
		})
	}

	broken := errors.New("暂时不可用")
	_, err := lostStrays(func() ([]telemetry.Stray, error) { return nil, broken }, nil)
	require.ErrorIs(t, err, broken)
	_, err = lostStrays(func() ([]telemetry.Stray, error) { return stray(1), nil },
		func(*telemetry.Stray) (bool, error) { return false, broken })
	require.ErrorIs(t, err, broken, "查询失败不能当作消息丢失")
}
