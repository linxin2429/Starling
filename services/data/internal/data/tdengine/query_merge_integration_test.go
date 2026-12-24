//go:build integration

package tdengine

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func (f queryFixture) mergeQueries(t *testing.T) {
	s, a := f.service(t)
	put := func(id uuid.UUID, db string, rows ...[]any) {
		t.Helper()
		c := f
		c.device = id
		c.put(t, db, "p", schema.ProductTable(db, c.key).Stable, "prop", []string{"ts", "c_obj__a"}, rows...)
	}
	at := func(sec int) time.Time { return f.now.Add(time.Duration(sec) * time.Second) }
	all, split, old, empty := idgen.New(), idgen.New(), idgen.New(), idgen.New()
	rows := [][]any{{at(61), 4}, {at(77), 5}, {at(80), 8}, {at(231), -1}, {at(301), -4}, {at(333), 3}}
	put(all, f.db.Name, rows...)
	// 模拟换档后仍使用旧路由的副本和换档之后的补报。
	put(split, f.db.Name, rows[0], rows[1], rows[3])
	put(split, "iot_d90", rows[2], rows[4], rows[5])
	put(old, f.db.Name, rows...)
	ctx := t.Context()
	r := query.AggregateRequest{
		Actor: a, ProductID: f.key.ProductID, DeviceIDs: []uuid.UUID{all, split, old, empty}, Paths: []string{"obj.A"},
		Range: query.Range{Start: f.now, End: at(420)}, Interval: time.Minute, TimeZone: "Asia/Kolkata",
		Functions: []query.Function{
			query.Count, query.First, query.Last, query.Minimum, query.Maximum, query.Sum, query.Average,
			query.Difference, query.Spread, query.TimeWeighted,
		},
	}
	for _, mode := range []query.Fill{query.None, query.Null, query.Previous, query.Next, query.Linear} {
		r.Fill = mode
		out, err := s.Aggregate(ctx, r)
		require.NoError(t, err)
		n := len(r.Functions)
		require.Len(t, out, n*4)
		for i, fn := range r.Functions {
			require.Equal(t, fn, out[i].Function)
			require.Equal(t, out[i].Samples, out[i+2*n].Samples)
			require.Empty(t, out[i+3*n].Samples)
			want := 7
			if mode == query.None {
				want = 3
			}
			require.Len(t, out[i].Samples, want)
			require.Len(t, out[i+n].Samples, want)
			// 拆库后 TWA 用各库首末采样的跨度加权，边界值不保证与单库完全相同。
			if fn != query.TimeWeighted {
				require.Equal(t, out[i].Samples, out[n+i].Samples, "mode %d fn %d", mode, fn)
			}
		}
	}
	// 两个库在同一时刻写入不同值，新库覆盖旧库。翻页无论方向都不遗漏。
	put(split, "iot_d90", []any{at(61), 42})
	raw := query.RawRequest{Actor: a, DeviceID: split, Properties: []string{"obj", "missing"}, Page: query.Page{Range: r.Range, Limit: 1}}
	for _, asc := range []bool{false, true} {
		raw.Ascending, raw.After = asc, query.Cursor{}
		for i := range rows {
			page, err := s.Raw(ctx, raw)
			require.NoError(t, err)
			require.Len(t, page.Items, 1)
			j := i
			if !asc {
				j = len(rows) - 1 - i
			}
			ts := rows[j][0].(time.Time)
			require.Equal(t, ts.UnixMilli(), page.Items[0].TS)
			if j == 0 {
				require.Equal(t, query.JSON(`{"A":42}`), page.Items[0].Values["obj"])
			}
			require.Equal(t, i < len(rows)-1, page.More)
			raw.After = query.Cursor{TS: ts}
		}
	}
}

func (f queryFixture) rawMerged(t *testing.T) {
	s, a := f.service(t)
	r := query.RawRequest{
		Actor: a, DeviceID: f.device, Properties: []string{"Temp", "arr", "txt", "missing"},
		Page: query.Page{Range: query.Range{Start: f.now, End: f.now.Add(3 * time.Minute)}, Limit: 1, Ascending: true},
	}
	for _, limit := range []int{1, 2 << 20} {
		s.MaxBytes = limit
		r.After = query.Cursor{}
		p, err := s.Raw(t.Context(), r)
		require.NoError(t, err)
		require.True(t, p.More)
		require.Len(t, p.Items, 1)
		require.Equal(t, map[string]any{"Temp": 0.1, "arr": query.JSON("[2]"), "txt": "hello"}, p.Items[0].Values)
		r.After = query.Cursor{TS: f.now}
		p, err = s.Raw(t.Context(), r)
		require.NoError(t, err)
		require.False(t, p.More)
		require.Len(t, p.Items, 1)
		require.Equal(t, map[string]any{"Temp": 0.3}, p.Items[0].Values)
	}
}
