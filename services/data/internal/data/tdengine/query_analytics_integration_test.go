//go:build integration

package tdengine

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/archive"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestAnalyticReaders(t *testing.T) {
	f := startQueryFixture(t)
	f.setup(t)
	t.Run("mirror", f.mirror)
	t.Run("samples", f.samples)
	t.Run("archive", f.archive)
	t.Run("rollups", f.rollups)
}

func (f queryFixture) mirror(t *testing.T) {
	ctx := t.Context()
	target := schema.MirrorTable(f.db.Name, f.key)
	cols, err := schema.MirrorColumns([]tsl.Column{{Name: "c_count", Type: tsl.ColumnInt, FirstVersion: 1}},
		schema.Directory{"count": f.dir["count"]})
	require.NoError(t, err)
	tables := Tables{Client: f.writer}
	require.NoError(t, tables.Ensure(ctx, schema.Plan{Target: target, Columns: cols}))
	names := []string{"ts", "mid", "receive_time", "source_partition", "source_seq", "c_count"}
	at := f.now.Add(17 * time.Second)
	f.put(t, f.db.Name, "rp", target.Stable, "rprop", names,
		[]any{at, idgen.Compact(idgen.New()), at, 0, int64(1), int32(1)},
		[]any{at, idgen.Compact(idgen.New()), at.Add(time.Second), 1, int64(1), int32(2)},
		[]any{at, idgen.Compact(idgen.New()), at.Add(2 * time.Second), 1, int64(2), int32(3)})
	other := f
	other.device = idgen.New()
	other.put(t, f.db.Name, "rp", target.Stable, "rprop", names,
		[]any{at, idgen.Compact(idgen.New()), at, 1, int64(1), int32(5)})
	r := ruleagg.MirrorRead{
		TenantID: f.key.TenantID, ProductID: f.key.ProductID, Database: f.db,
		Devices: []uuid.UUID{f.device, other.device}, Upper: []int64{1, 1}, Field: f.dir["count"].Columns[0],
		Page: query.Page{Range: query.Range{Start: at, End: at.Add(time.Minute)}, Ascending: true, Limit: 2},
	}
	counts, err := f.Counts(ctx, r, nil)
	require.NoError(t, err)
	require.Equal(t, map[uuid.UUID]int64{f.device: 2, other.device: 1}, counts)
	first, err := f.Candidates(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, first, 2)
	r.After = first[1].Cursor
	second, err := f.Candidates(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, second, 1)
	for _, x := range append(first, second...) {
		require.EqualValues(t, 1, x.Sequence)
		require.Equal(t, at.UnixMilli(), x.TS.UnixMilli())
		require.NotEqual(t, int64(3), x.Value)
	}
}

func (f queryFixture) samples(t *testing.T) {
	ctx := t.Context()
	d := query.Target{DeviceID: f.device, ProductID: f.key.ProductID}
	span := query.Range{Start: f.now, End: f.now.Add(time.Hour)}
	r := analytics.DeviceRead(f.key.TenantID, d, span, f.dir["Huge"].Columns[0])
	r.Database, r.Limit, r.Ascending = f.db, 100, true
	rows, err := f.Samples(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	r.Source = coverage.Event
	r.StartEvent, r.StopEvent = "run", "stop"
	f.put(t, f.db.Name, "ev", schema.Events, schema.Events, []string{"ts", "mid", "event_id"},
		[]any{f.now, idgen.Compact(idgen.New()), "run"}, []any{
			f.now.Add(time.Second),
			idgen.Compact(idgen.New()), "stop",
		})
	rows, err = f.Samples(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, true, rows[0].Value)
	require.Equal(t, false, rows[1].Value)
	r.Source = coverage.Status
	f.put(t, f.db.Name, "st", schema.Status, schema.Status, []string{"ts", "mid", "epoch", "state"},
		[]any{f.now, idgen.Compact(idgen.New()), int64(7), "sleep"})
	rows, err = f.Samples(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "SLEEP", rows[0].Value)
}

func (f queryFixture) archive(t *testing.T) {
	ctx := t.Context()
	rule, record, input := idgen.New(), idgen.New(), idgen.New()
	digest := strings.Repeat("d", 64)
	target := schema.Target{Database: schema.OpsDatabase, Stable: schema.RuleExec}
	tables := Tables{Client: f.writer}
	require.NoError(t, tables.Ensure(ctx, schema.Plan{Target: target, Columns: schema.Fixed(target.Stable)}))
	r := archive.DigestRead{
		TenantID: f.key.TenantID, RuleID: rule, IDs: []uuid.UUID{record},
		Range: query.Range{Start: f.now, End: f.now.Add(time.Millisecond)},
	}
	vals := []any{
		f.now, idgen.Compact(record), idgen.Compact(idgen.New()), idgen.Compact(idgen.New()),
		idgen.Compact(idgen.New()),
		idgen.Compact(input), idgen.Compact(input), int64(1), int32(0), "succeeded", "property",
		int64(777), int64(2), int64(0), false, digest,
	}
	batch := &tdx.Batch{
		DB: target.Database, STable: target.Stable, Kind: target.Stable, TagNames: []string{"tenant_id", "rule_id"},
		Columns: []string{
			"ts", "mid", "execution_id", "binding_id", "version_id", "input_mid", "root_mid", "revision", "hop",
			"state", "source_kind", "duration_ms", "action_count", "failed_count", "restricted", "wire_digest",
		},
		Tables: []tdx.TableRows{{
			Name: "rx_" + idgen.Compact(rule), Tags: []string{idgen.Compact(r.TenantID), idgen.Compact(rule)},
			Rows: [][]any{vals},
		}},
	}
	result, err := f.writer.WriteBatch(ctx, batch)
	require.NoError(t, err)
	require.Empty(t, result.Invalid)
	rows, err := f.Digests(ctx, r, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, digest, rows[0].SHA256)
	read := archive.Read{
		TenantID: r.TenantID, Filter: archive.Filter{RuleID: rule, InputMID: input},
		Page: query.Page{Range: r.Range, Limit: 100},
	}
	records, err := f.Records(ctx, read, nil)
	require.NoError(t, err)
	require.Len(t, records, 1)
	require.Equal(t, input, records[0].InputMID)
	require.Equal(t, uuid.Nil, records[0].DeviceID)
	read.TenantID = idgen.New()
	records, err = f.Records(ctx, read, nil)
	require.NoError(t, err)
	require.Empty(t, records)
}

func (f queryFixture) rollups(t *testing.T) {
	ctx := t.Context()
	w := Writer{Client: f.writer, Clock: clock.Real()}
	for _, grain := range []string{"hour", "day"} {
		target := schema.Target{Database: schema.RollupDatabase, Stable: rollupStable(grain)}
		tables := Tables{Client: f.writer}
		require.NoError(t, tables.Ensure(ctx, schema.Plan{Target: target, Columns: schema.Fixed(target.Stable)}))
		step := rollup.Step(grain)
		b := rollup.Batch{
			ID: idgen.New(), TenantID: f.key.TenantID, ProductID: f.key.ProductID, WindowID: idgen.New(),
			GenerationID: idgen.New(),
			Devices:      []uuid.UUID{f.device}, Paths: []string{"Huge", "Temp", "count"},
			Start: f.now.Truncate(step), Granularity: grain, Page: 1,
		}
		fields, err := rollup.Fields(f.dir, b.Paths)
		require.NoError(t, err)
		r := query.AggregateRead{
			TenantID: b.TenantID, ProductID: b.ProductID, Database: f.db, DeviceIDs: b.Devices, Column: fields[0],
			Range: query.Range{Start: b.Start, End: b.Start.Add(step)}, Interval: step, Windows: 1,
		}
		rows, err := f.RollupRaw(ctx, r, nil)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.EqualValues(t, 2, rows[0].Count)
		x := rows[0]
		metrics := []analytics.Metric{{
			Count: x.Count, FirstTS: x.FirstTS, LastTS: x.LastTS, First: x.First, Last: x.Last,
			Max: x.Max, Min: x.Min, Sum: x.Sum,
		}, {}, {}}
		require.NoError(t, metrics[1].Add(f.now.UnixMilli(), 0.5))
		for range 2 {
			require.NoError(t, w.WriteRollup(ctx, b, fields, metrics))
		}
		n, err := f.PublishedCount(ctx, inspection.Published{
			TenantID: b.TenantID, ProductID: b.ProductID, GenerationID: b.GenerationID,
			Granularity: grain, WindowStart: b.Start, Revision: 1,
		}, nil)
		require.NoError(t, err)
		require.EqualValues(t, 3, n)
		read := rollup.PublishedRead{
			TenantID: b.TenantID, ProductID: b.ProductID, Devices: b.Devices, Paths: b.Paths,
			Granularity: grain, Generations: []uuid.UUID{b.GenerationID}, Range: r.Range, Limit: 4,
		}
		items, err := f.Published(ctx, read, nil)
		require.NoError(t, err)
		require.Len(t, items, 3)
		seen := map[string]analytics.Metric{}
		for i := range items {
			item := &items[i]
			require.Equal(t, item.DeviceID, f.device)
			require.Equal(t, item.GenerationID, b.GenerationID)
			seen[item.Path] = item.Metric
		}
		for i, path := range b.Paths {
			require.Equal(t, metrics[i], seen[path])
		}
	}
}
