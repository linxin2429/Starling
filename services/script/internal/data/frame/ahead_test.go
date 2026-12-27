package frame

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/script/internal/biz"
)

func TestAhead(t *testing.T) {
	for _, tc := range []struct {
		name            string
		count, size, in int
	}{
		{"没有后续输入", 0, 0, 0},
		{"全部送入", 3, 100, 3},
		{"条数上限", 40, 100, MaxAhead},
		{"总大小上限", 10, 20 << 10, 3},
		{"单条超过总大小上限", 2, maxAheadBytes, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := make([]biz.Input, tc.count)
			for i := range inputs {
				inputs[i] = biz.Input{Topic: "abcd", Data: make([]byte, tc.size-4)}
			}
			require.Len(t, Ahead(inputs), tc.in)
		})
	}
}
