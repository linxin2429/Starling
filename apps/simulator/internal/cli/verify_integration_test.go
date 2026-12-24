//go:build integration

package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/network"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/recordfile"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/tdengine"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// 建库与写入只用于建立测试数据。待测路径使用受限账号和禁止 DDL 的专用适配器。
func startDatabase(t *testing.T) (*tdx.Client, tdx.Config) {
	t.Helper()
	ctx := t.Context()
	cleanup := context.WithoutCancel(ctx)
	nw, err := network.New(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, nw.Remove(cleanup)) })
	node, err := testutil.StartTDengine(ctx, testutil.WithTDengineNetwork(nw, "td-main"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Terminate(cleanup)) })
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{node.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	writer, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Close()) })
	for _, name := range []string{"iot_d30", "iot_d90", "iot_trace"} {
		spec, ok := tdx.LookupDatabase(name)
		require.True(t, ok)
		_, err = writer.EnsureDatabase(ctx, tdx.DatabaseOptions{Name: name, KeepDays: spec.KeepDays, DurationDays: spec.DurationDays, Replica: 1, CacheModel: tdx.CacheModelBoth})
		require.NoError(t, err)
	}
	cfg.User, cfg.Password = tdx.ReaderAccount, rand.Text()+"aA1!"
	_, err = writer.CreateBusinessAccount(ctx, cfg.User, cfg.Password)
	require.NoError(t, err)
	adapter, err := testutil.StartTDengine(ctx, testutil.WithTDengineNetwork(nw, "td-select"), testutil.WithAdapterOnly("td-main:6030"),
		testutil.WithTaosAdapterConfig("../../../../deploy/tdengine/taosadapter-reader.toml"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, adapter.Terminate(cleanup)) })
	cfg.Endpoints = []string{adapter.Endpoint}
	return writer, cfg
}

type seedData struct {
	writer *tdx.Client
	series verify.Series
	device string
	stamp  time.Time
}

func compact(s string) string { return strings.ReplaceAll(s, "-", "") }

func (d *seedData) write(t *testing.T, name, prefix string, fields []tdx.Column, rows [][]any) {
	t.Helper()
	db := d.series.DB
	if name == "msg_log" {
		db = "iot_trace"
	}
	cols := []tdx.Column{{Name: "ts", Type: tdx.TypeTimestamp}}
	if prefix != "p" {
		cols = append(cols, tdx.Column{Name: "mid", Type: tdx.Varchar(32), PrimaryKey: true})
	}
	cols = append(cols, fields...)
	tags := []string{"tenant_id", "product_id", "device_id"}
	st := tdx.SuperTable{Name: name, DB: db, Columns: cols}
	for _, tag := range tags {
		st.Tags = append(st.Tags, tdx.Column{Name: tag, Type: tdx.Varchar(32)})
	}
	_, err := d.writer.EnsureSuperTable(t.Context(), st)
	require.NoError(t, err)
	names := make([]string, len(cols))
	for i := range cols {
		names[i] = cols[i].Name
	}
	values := []string{compact(d.series.Tenant), compact(d.series.Product), compact(d.device)}
	res, err := d.writer.WriteBatch(t.Context(), &tdx.Batch{
		DB: db, STable: name, Kind: prefix, Columns: names, TagNames: tags,
		Tables: []tdx.TableRows{{Name: prefix + "_" + compact(d.device), Tags: values, Rows: rows}},
	})
	require.NoError(t, err)
	require.Empty(t, res.Invalid)
	require.Equal(t, len(rows), res.Affected)
}

func TestVerifyTDengine(t *testing.T) {
	writer, cfg := startDatabase(t)
	ctx := t.Context()
	f := newFixture(t, "127.0.0.1:1883")
	path := f.recorded(t, "report", true)
	records, err := recordfile.Open(path, false)
	require.NoError(t, err)
	s := verify.Series{DB: "iot_d90", Tenant: f.product.TenantID, Product: f.product.ProductID, Devices: 1, Span: verify.Span{Start: records.Runs[0].StartMS, End: records.Runs[0].EndMS}}
	require.NoError(t, records.Close())
	d := &seedData{writer: writer, series: s, device: f.device.DeviceID, stamp: time.UnixMilli(s.Start + 1500).UTC()}
	field, err := tsl.ColumnName("seq", "")
	require.NoError(t, err)
	stable := "prop_" + compact(s.Product)
	cols := []tdx.Column{{Name: field, Type: tdx.TypeBigInt}}
	b, err := os.ReadFile(f.config)
	require.NoError(t, err)
	b = fmt.Appendf(b, "\ntdengine: {endpoints: [%q], user: %q, password: %q}\n", cfg.Endpoints[0], cfg.User, cfg.Password)
	require.NoError(t, os.WriteFile(f.config, b, 0o600))
	args := []string{"verify", "uplink", "--run", path, "--wait", "0s", "--config", f.config}
	require.Contains(t, f.execute(t, 3, args...), `"missing":1`)
	require.NoError(t, os.Remove(filepath.Join(path, "verify-uplink.json")))
	d.write(t, stable, "p", cols, [][]any{{d.stamp, int64(1)}})
	for _, other := range []string{"iot_d30", "iot_d365"} {
		require.NoError(t, os.WriteFile(f.config, bytes.ReplaceAll(b, []byte(s.DB), []byte(other)), 0o600))
		f.execute(t, badConfig, args...)
		require.NoFileExists(t, filepath.Join(path, "verify-uplink.json"))
	}
	require.NoError(t, os.WriteFile(f.config, b, 0o600))
	require.Contains(t, f.execute(t, ok, args...), `"expected":1`)
	r, err := tdengine.Open(ctx, cfg, clock.Real())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	require.ElementsMatch(t, []string{"iot_d30", "iot_d90", "iot_d365", "iot_d1095"}, r.Databases())
	_, err = r.Counts(ctx, s, "invalid")
	require.Error(t, err)
	other := s
	other.Tenant = idgen.NewString()
	cells, err := r.Counts(ctx, other, "property")
	require.NoError(t, err)
	require.Empty(t, cells)
	cells, err = r.Counts(ctx, s, "property")
	require.NoError(t, err)
	require.Equal(t, []verify.Cell{{Device: d.device, MS: s.Start, Rows: 1}}, cells)
	mid := idgen.NewString()
	d.write(t, "event", "ev", []tdx.Column{{Name: "event_id", Type: tdx.Varchar(64)}}, [][]any{{d.stamp, compact(mid), "sample"}})
	require.Contains(t, f.execute(t, 3, args...), `"extra":1`)
	events, err := r.Events(ctx, s, d.device, []string{mid, idgen.NewString()})
	require.NoError(t, err)
	require.Equal(t, map[string]int{mid: 1}, events)
	d.write(t, "prop_ext", "px", []tdx.Column{{Name: "prop_id", Type: tdx.Varchar(64)}}, [][]any{{d.stamp, compact(mid), "extra"}})
	cells, err = r.Counts(ctx, s, "ext")
	require.NoError(t, err)
	require.Equal(t, []verify.Cell{{Device: d.device, MS: s.Start, Rows: 1}}, cells)
	d.checkTrace(t, r, mid)
	d.checkArchive(t, r, mid)
	d.checkPagination(t, r, stable, cols)
	d.checkCounts(t, r)
}

func (d *seedData) checkTrace(t *testing.T, r *tdengine.Reader, mid string) {
	t.Helper()
	d.write(t, "msg_log", "msg", []tdx.Column{
		{Name: "device_message_id", Type: tdx.Varchar(64)},
		{Name: "method", Type: tdx.Varchar(256)},
		{Name: "code", Type: tdx.TypeInt},
		{Name: "event_count", Type: tdx.TypeInt},
		{Name: "duplicate", Type: tdx.TypeBool},
	}, [][]any{{d.stamp, compact(mid), "TEST-1", "thing.property.post", 200, 1, false}})
	trace, err := r.Traces(t.Context(), d.series, d.device, "TEST-1")
	require.NoError(t, err)
	require.Equal(t, []verify.Trace{{ID: "TEST-1", Mid: mid, Method: "thing.property.post", Code: 200, Events: 1}}, trace)
	trace, err = r.Traces(t.Context(), d.series, d.device, "TEST-2")
	require.NoError(t, err)
	require.Empty(t, trace)
	other := d.series
	other.Product = idgen.NewString()
	trace, err = r.Traces(t.Context(), other, d.device, "TEST-1")
	require.NoError(t, err)
	require.Empty(t, trace)
	other = d.series
	other.Tenant = idgen.NewString()
	events, err := r.Events(t.Context(), other, d.device, []string{mid})
	require.NoError(t, err)
	require.Empty(t, events)
	points, err := r.Points(t.Context(), other, d.device)
	require.NoError(t, err)
	require.Empty(t, points)
	points, err = r.Points(t.Context(), d.series, idgen.NewString())
	require.NoError(t, err)
	require.Empty(t, points)
}

func (d *seedData) checkArchive(t *testing.T, r *tdengine.Reader, mid string) {
	t.Helper()
	d.write(t, "cmd_log", "cmd", []tdx.Column{
		{Name: "revision", Type: tdx.TypeBigInt},
		{Name: "state", Type: tdx.Varchar(16)},
		{Name: "reply_code", Type: tdx.TypeInt},
		{Name: "error_reason", Type: tdx.Varchar(64)},
	}, [][]any{{d.stamp, compact(mid), int64(4), "succeeded", 200, nil}})
	commands, err := r.Archive(t.Context(), d.series)
	require.NoError(t, err)
	require.Equal(t, []verify.Command{{ID: mid, Device: d.device, Revision: 4, State: "succeeded", ReplyCode: 200, CreatedMS: d.stamp.UnixMilli()}}, commands)
}

func (d *seedData) checkPagination(t *testing.T, r *tdengine.Reader, stable string, cols []tdx.Column) {
	t.Helper()
	// 跨越读取上限，且每毫秒有两条同设备记录，二分后仍须保留全部 mid。
	points, status := make([][]any, 0, 4097), make([][]any, 0, 4098)
	expected := make([]verify.Status, 0, 4097)
	for i := range 4097 {
		ts := d.stamp.Add(time.Duration(i+1) * time.Millisecond)
		points = append(points, []any{ts, int64(i + 2)})
		mid := idgen.NewV7At(ts).String()
		status = append(status, []any{d.stamp.Add(time.Duration((i+1)/2) * time.Millisecond), compact(mid), "offline"})
		expected = append(expected, verify.Status{Device: d.device, Mid: mid, State: "offline"})
	}
	status = append(status, []any{d.stamp.Add(5 * time.Second), compact(idgen.NewString()), "online"})
	d.write(t, stable, "p", cols, points)
	d.write(t, "status_log", "st", []tdx.Column{{Name: "state", Type: tdx.Varchar(16)}}, status)
	got, err := r.Points(t.Context(), d.series, d.device)
	require.NoError(t, err)
	require.Len(t, got, len(points)+1)
	for i, v := range got {
		require.Equal(t, verify.Point{MS: d.stamp.UnixMilli() + int64(i), Seq: int64(i + 1)}, v)
	}
	offline, err := r.Statuses(t.Context(), d.series, false)
	require.NoError(t, err)
	slices.SortFunc(offline, func(a, b verify.Status) int { return strings.Compare(a.Mid, b.Mid) })
	require.Equal(t, expected, offline)
	all, err := r.Statuses(t.Context(), d.series, true)
	require.NoError(t, err)
	require.Len(t, all, len(expected)+1)
	require.True(t, slices.ContainsFunc(all, func(row verify.Status) bool { return row.State == "online" }))
}

// 准备三个子表，分别写入五个完整分组、稀疏分组和另一个产品。首尾窗口只读半开区间内的行。
func (d *seedData) checkCounts(t *testing.T, r *tdengine.Reader) {
	t.Helper()
	base := d.stamp.UTC().Truncate(time.Minute).Add(-10 * time.Minute)
	s := d.series
	s.Start = base.UnixMilli() + 20
	s.End = base.Add(5*time.Minute).UnixMilli() - 20
	s.Devices = 2
	var wanted []verify.Cell
	for i := range 3 {
		seed := *d
		seed.device = idgen.NewString()
		if i == 2 {
			seed.series.Product = idgen.NewString()
		}
		var rows [][]any
		for m := range 5 {
			if i == 1 && m%2 != 0 {
				continue
			}
			at := base.Add(time.Duration(m) * time.Minute)
			rows = append(rows, []any{at.Add(time.Second), compact(idgen.NewString()), "sample"})
			if i != 2 {
				wanted = append(wanted, verify.Cell{Device: seed.device, MS: at.UnixMilli(), Rows: 1})
			}
		}
		rows = append(rows, []any{time.UnixMilli(s.Start - 1), compact(idgen.NewString()), "sample"},
			[]any{time.UnixMilli(s.End), compact(idgen.NewString()), "sample"})
		seed.write(t, "event", "ev", []tdx.Column{{Name: "event_id", Type: tdx.Varchar(64)}}, rows)
	}
	got, err := r.Counts(t.Context(), s, "event")
	require.NoError(t, err)
	require.ElementsMatch(t, wanted, got)
	s.Devices--
	_, err = r.Counts(t.Context(), s, "event")
	require.ErrorContains(t, err, "子表分组多于压测设备数")
}
