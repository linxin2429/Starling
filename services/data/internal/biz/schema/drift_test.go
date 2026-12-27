package schema

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

type metadata struct {
	tables                   map[string][]actualTable
	expected                 map[string]map[string]map[string]string
	offline, missing, broken string
	calls                    []string
}

func (m *metadata) Names(_ context.Context, db string) ([]string, error) {
	m.calls = append(m.calls, db+".names")
	if db == m.offline {
		return nil, ErrTDUnavailable
	}
	names := make([]string, 0, len(m.tables[db]))
	for _, tb := range m.tables[db] {
		names = append(names, tb.name)
	}
	return names, nil
}

func (m *metadata) Actual(_ context.Context, target Target) ([]Column, []Column, error) {
	m.calls = append(m.calls, target.Database+"."+target.Stable)
	if target.Stable == m.missing {
		return nil, nil, ErrTableMissing
	}
	for _, tb := range m.tables[target.Database] {
		if tb.name == target.Stable {
			return tb.columns, tb.tags, nil
		}
	}
	return nil, nil, ErrTableMissing
}

func (m *metadata) Registered(_ context.Context, db string) (map[string]map[string]string, error) {
	m.calls = append(m.calls, db+".registered")
	if db == m.broken {
		return nil, errors.New("pg")
	}
	return m.expected[db], nil
}

func TestDrift(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &metadata{
			tables: map[string][]actualTable{
				"db1": {
					{"prop_unknown", []Column{col("ts", "TIMESTAMP")}, Tags()},
					{
						"prop",
						[]Column{col("ts", "TIMESTAMP"), text("c_v", 12), col("c_n", "NCHAR")},
						append(Tags(), col("extra", "NCHAR")),
					},
				},
				"db2": {{"deleted", []Column{col("ts", "TIMESTAMP"), text("c_v", 2)}, Tags()}},
			},
			expected: map[string]map[string]map[string]string{
				"db1": {"prop": {"ts": "TIMESTAMP", "c_v": "VARCHAR(8)"}},
				"db2": {"deleted": {"ts": "TIMESTAMP", "c_v": "VARCHAR(8)", "future": "INT"}},
			},
		}
		var totals map[string]int
		var complete bool
		var items []Drift
		c := &Checker{
			Clock: clock.Real(), Databases: []string{"db1", "db2"}, Tables: m, Registry: m,
			Report: func(d Drift) { items = append(items, d) },
			Update: func(counts map[string]int, ok bool) { totals, complete = counts, ok },
		}
		start := time.Now()
		require.NoError(t, c.Check(t.Context()))
		assert.True(t, complete)
		assert.Equal(t, 100*time.Millisecond, time.Since(start))
		assert.Equal(t, []string{
			"db1.names", "db1.prop_unknown", "db1.prop", "db1.registered",
			"db2.names", "db2.deleted", "db2.registered",
		}, m.calls)
		want := map[string]int{"tag": 1, "width": 1, "stable": 1, "column": 1}
		assert.Equal(t, want, totals)
		require.Len(t, items, 4)
		for i := range items {
			assert.Equal(t, "db1", items[i].Database)
		}
		for _, change := range []func(){
			func() { m.offline = "db1" },
			func() { m.offline = ""; m.missing = "prop" },
			func() { m.missing = ""; m.broken = "db1" },
		} {
			change()
			require.Error(t, c.Check(t.Context()))
			assert.False(t, complete)
			assert.Equal(t, want, totals)
		}
		m.broken = ""
		m.tables["db1"] = slices.Clone(m.tables["db2"])
		m.expected["db1"] = m.expected["db2"]
		require.NoError(t, c.Check(t.Context()))
		assert.True(t, complete)
		assert.Equal(t, map[string]int{"tag": 0, "width": 0, "stable": 0, "column": 0}, totals)
	})
}

func TestDriftLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &metadata{offline: "db"}
		c := &Checker{
			Clock: clock.Real(), Interval: time.Hour, Databases: []string{"db"},
			Tables: m, Registry: m, Update: func(map[string]int, bool) {},
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		attempts := 0
		start := time.Now()
		c.Run(ctx, func(err error) {
			assert.ErrorIs(t, err, ErrTDUnavailable)
			attempts++
			if attempts == 2 {
				cancel()
			}
		})
		assert.Equal(t, time.Hour+20*time.Millisecond, time.Since(start))
		require.ErrorIs(t, c.Check(ctx), context.Canceled)
	})
}
