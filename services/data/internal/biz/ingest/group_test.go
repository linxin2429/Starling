package ingest

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestGroupColumnMembership(t *testing.T) {
	t.Parallel()
	first := Row{
		Target: schema.Target{Database: "iot_d30", Stable: "s"},
		Values: map[string]any{"z": nil, "a": true},
	}
	for _, tc := range []struct {
		name   string
		db     string
		values map[string]any
		groups int
	}{
		{"相同列含空值", "iot_d30", map[string]any{"a": nil, "z": false}, 1},
		{"中间行列数相同但名称不同", "iot_d30", map[string]any{"a": nil, "b": false}, 2},
		{"中间行较稀疏", "iot_d30", map[string]any{"z": nil}, 2},
		{"中间行跨档位", "iot_d90", first.Values, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			middle := first
			middle.Target.Database = tc.db
			middle.Values = tc.values
			rows := []Row{first, middle, first}
			all := Group(rows)
			require.Len(t, all, tc.groups)
			assert.Equal(t, []string{"ts", "a", "z"}, all[0].Columns)
			if len(all) == 1 {
				assert.Equal(t, rows, all[0].Rows)
			} else {
				assert.Equal(t, []Row{first, first}, all[0].Rows)
				assert.Equal(t, []Row{middle}, all[1].Rows)
			}
			for i := range all {
				assert.Equal(t, all[i].sub(all[i].Rows).Bytes, all[i].Bytes)
			}
		})
	}
}

func TestGroupByteLimit(t *testing.T) {
	t.Parallel()
	rows := []Row{{Values: map[string]any{"v": "x"}}, {Values: map[string]any{"v": ""}}}
	padding := maxBytes - Group(rows)[0].Bytes
	rows[1].Values["v"] = strings.Repeat("x", padding-1)
	all := Group(rows)
	require.Len(t, all, 1)
	assert.Equal(t, maxBytes-1, all[0].Bytes)
	rows[1].Values["v"] = strings.Repeat("x", padding)
	require.Len(t, Group(rows), 2)
}
