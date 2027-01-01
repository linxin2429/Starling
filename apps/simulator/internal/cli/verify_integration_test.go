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

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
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

// 让命令使用测试数据库，返回写入后的完整配置。
func (f *fixture) connect(t *testing.T, cfg tdx.Config) []byte {
	t.Helper()
	b, err := os.ReadFile(f.config)
	require.NoError(t, err)
	b = fmt.Appendf(b, "\ntdengine: {endpoints: [%q], user: %q, password: %q}\n", cfg.Endpoints[0], cfg.User, cfg.Password)
	require.NoError(t, os.WriteFile(f.config, b, 0o600))
	return b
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
	b := f.connect(t, cfg)
	args := []string{"verify", "uplink", "--run", path, "--wait", "0s", "--config", f.config}
	out := f.execute(t, 3, args...)
	require.Contains(t, out, `"missing":1`)
	require.Contains(t, out, "没有可关联的追踪")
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
	times, err := r.EventTimes(ctx, s, d.device)
	require.NoError(t, err)
	require.Equal(t, []int64{d.stamp.UnixMilli()}, times)
	times, err = r.EventTimes(ctx, other, d.device)
	require.NoError(t, err)
	require.Empty(t, times)
	d.write(t, "prop_ext", "px", []tdx.Column{{Name: "prop_id", Type: tdx.Varchar(64)}}, [][]any{{d.stamp, compact(mid), "extra"}})
	cells, err = r.Counts(ctx, s, "ext")
	require.NoError(t, err)
	require.Equal(t, []verify.Cell{{Device: d.device, MS: s.Start, Rows: 1}}, cells)
	d.checkTrace(t, r, mid)
	d.checkArchive(t, r, mid)
	d.checkPagination(t, r, stable, cols)
	d.checkCounts(t, r)
	checkSamples(t, writer, cfg)
}

// 写入一条报文追踪，dropped 为空表示没有丢弃数据点。
func (d *seedData) trace(t *testing.T, mid, id string, code int, duplicate bool, dropped any) {
	t.Helper()
	d.write(t, "msg_log", "msg", []tdx.Column{
		{Name: "device_message_id", Type: tdx.Varchar(64)},
		{Name: "method", Type: tdx.Varchar(256)},
		{Name: "code", Type: tdx.TypeInt},
		{Name: "event_count", Type: tdx.TypeInt},
		{Name: "duplicate", Type: tdx.TypeBool},
		{Name: "dropped", Type: tdx.Varchar(16000)},
	}, [][]any{{d.stamp, compact(mid), id, "thing.property.post", code, 1, duplicate, dropped}})
}

func (d *seedData) checkTrace(t *testing.T, r *tdengine.Reader, mid string) {
	t.Helper()
	d.trace(t, mid, "TEST-1", 200, false, nil)
	trace, err := r.Traces(t.Context(), d.series, d.device, "TEST-1")
	require.NoError(t, err)
	require.Equal(t, []verify.Trace{{ID: "TEST-1", Mid: mid, Method: "thing.property.post", Code: 200, Events: 1}}, trace)
	partial := idgen.NewString()
	d.trace(t, partial, "TEST-3", 200, false, `["v1"]`)
	trace, err = r.Traces(t.Context(), d.series, d.device, "TEST-3")
	require.NoError(t, err)
	require.Equal(t, []verify.Trace{{ID: "TEST-3", Mid: partial, Method: "thing.property.post", Code: 200, Events: 1, Dropped: true}}, trace)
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

// 记录一次只发出一条批量上报的运行，它含两组属性、一条超长属性与一个事件，并被抽为样本。
func (f *fixture) sampled(t *testing.T, id, name string, start int64, attempts int) string {
	t.Helper()
	p, device := f.product, f.device.DeviceID
	run := &ledger.Run{
		ID: id, Scenario: name, Shard: "0/1", Version: "dev", Digest: "sha", Devices: 1,
		StartMS: start, EndMS: start + 60000, Phases: []scenario.Period{{Name: "steady", StartMS: start, EndMS: start + 60000, Measure: true}},
		Products: []ledger.Product{{ProductID: p.ProductID, ProductKey: p.ProductKey, TenantID: p.TenantID, DebounceMS: p.DebounceMS, NeedsExt: true, Devices: []string{device}}},
	}
	files, err := recordfile.Begin(f.dir, run, clock.Real())
	require.NoError(t, err)
	book := ledger.NewDevice(device, p.TenantID, p.ProductID, run.StartMS, run.EndMS, true)
	stats := ledger.NewStats(run, []string{"main"})
	for _, check := range []string{"online", "clock"} {
		stats.Check(check, true)
	}
	message := load.Message{Kind: load.Batch, Seq: 1, Properties: 2, Events: 1, Extra: true, Timestamp: start + 1500}
	book.Enqueued(message, "TEST-1")
	stats.Complete(0, book, &ledger.Flight{Message: message, Sampled: true, Outcome: ledger.Outcome{
		ID: "TEST-1", Result: "ok", Code: 200, Committed: true, Attempts: attempts, SentMS: start + 1500,
	}})
	report := stats.Close()
	require.NoError(t, files.Finish(run, &report, stats, []*ledger.Device{book}))
	require.NoError(t, files.Close())
	return filepath.Join(f.dir, id)
}

// 依次写入同一条报文的落库结果与追踪，核对默认产品、开启调试的产品与停机场景的抽样结论。
func checkSamples(t *testing.T, writer *tdx.Client, cfg tdx.Config) {
	t.Helper()
	f := newFixture(t, "127.0.0.1:1883")
	f.connect(t, cfg)
	start := clock.Real().Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute).UnixMilli()
	normal := f.sampled(t, "normal", "smoke", start, 1)
	outage := f.sampled(t, "outage", "p2-tdengine-outage", start, 1)
	resent := f.sampled(t, "resent", "smoke", start, 2)
	expect := func(path string, code int, texts ...string) {
		t.Helper()
		out := f.execute(t, code, "verify", "uplink", "--run", path, "--wait", "0s", "--config", f.config)
		for _, text := range append(texts, `"samples":1`, `"excluded":0`) {
			require.Contains(t, out, text)
		}
	}
	d := &seedData{
		writer: writer, device: f.device.DeviceID, stamp: time.UnixMilli(start + 1500).UTC(),
		series: verify.Series{DB: "iot_d90", Tenant: f.product.TenantID, Product: f.product.ProductID},
	}
	field, err := tsl.ColumnName("seq", "")
	require.NoError(t, err)
	property := func(i int) {
		d.write(t, "prop_"+compact(d.series.Product), "p", []tdx.Column{{Name: field, Type: tdx.TypeBigInt}},
			[][]any{{d.stamp.Add(time.Duration(i) * time.Millisecond), int64(i + 1)}})
	}
	event := func() {
		d.write(t, "event", "ev", []tdx.Column{{Name: "event_id", Type: tdx.Varchar(64)}},
			[][]any{{d.stamp.Add(2 * time.Millisecond), compact(idgen.NewString()), "sample"}})
	}
	property(0)
	d.write(t, "prop_ext", "px", []tdx.Column{{Name: "prop_id", Type: tdx.Varchar(64)}}, [][]any{{d.stamp, compact(idgen.NewString()), "extra"}})
	expect(normal, 3, `"missing":2`, `"mismatch":2`, "属性样本时间戳未命中", "事件样本时间戳未命中")
	event()
	expect(normal, 3, `"missing":1`, `"mismatch":1`, "属性样本时间戳未命中")
	property(1)
	expect(normal, ok, `"mismatch":0`)
	expect(outage, ok, `"mismatch":0`)
	event()
	expect(normal, 3, `"extra":1`, `"mismatch":1`, "事件样本重复写入")
	expect(resent, ok, `"mismatch":0`)
	d.trace(t, idgen.NewString(), "TEST-1", 200, false, nil)
	d.trace(t, idgen.NewString(), "TEST-1", 200, true, nil)
	expect(resent, ok, `"mismatch":0`)
	abnormal := idgen.NewString()
	d.trace(t, abnormal, "TEST-1", 200, false, `["v1@1"]`)
	expect(resent, 3, `"mismatch":1`, "样本有异常追踪：部分丢弃")
	d.trace(t, abnormal, "TEST-1", 6106, false, nil)
	expect(resent, 3, `"mismatch":1`, "样本有异常追踪：处理失败", abnormal)
}

func (d *seedData) checkArchive(t *testing.T, r *tdengine.Reader, mid string) {
	t.Helper()
	// 每个修订各占一行，读取端原样返回，由核对逻辑取最新修订。
	d.write(t, "cmd_log", "cmd", []tdx.Column{
		{Name: "revision", Type: tdx.TypeBigInt},
		{Name: "state", Type: tdx.Varchar(16)},
		{Name: "reply_code", Type: tdx.TypeInt},
		{Name: "error_reason", Type: tdx.Varchar(64)},
		{Name: "command_mid", Type: tdx.Varchar(32)},
	}, [][]any{
		{d.stamp, compact(idgen.NewString()), int64(3), "delivered", nil, nil, compact(mid)},
		{d.stamp, compact(idgen.NewString()), int64(4), "succeeded", 200, nil, compact(mid)},
	})
	commands, err := r.Archive(t.Context(), d.series)
	require.NoError(t, err)
	require.ElementsMatch(t, []verify.Command{
		{ID: mid, Device: d.device, Revision: 3, State: "delivered", CreatedMS: d.stamp.UnixMilli()},
		{ID: mid, Device: d.device, Revision: 4, State: "succeeded", ReplyCode: 200, CreatedMS: d.stamp.UnixMilli()},
	}, commands)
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
