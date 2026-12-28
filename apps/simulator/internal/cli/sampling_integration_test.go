//go:build integration

package cli

import (
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/recordfile"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/tdengine"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
)

type observation struct {
	id                string
	ms, received, seq int64
	temp              float64
}

func recordTwo(t *testing.T) (*fixture, ledger.Run, []observation) {
	t.Helper()
	h := &responder{server: mqtt.New(&mqtt.Options{InlineClient: true, Logger: slog.New(slog.DiscardHandler)})}
	received := make(chan observation, 4)
	h.observe = func(c *mqtt.Client, packet packets.Packet, req alink.Request) {
		at := clock.Real().Now().UnixMilli()
		assert.Equal(t, byte(5), c.Properties.ProtocolVersion)
		assert.Equal(t, byte(1), packet.FixedHeader.Qos)
		info, err := topic.Classify(packet.TopicName)
		assert.NoError(t, err)
		assert.Equal(t, "thing.property.post", info.Method)
		var fields struct {
			Seq  int64   `json:"seq"`
			Temp float64 `json:"temp"`
		}
		assert.NoError(t, json.Unmarshal(req.Params, &fields, json.RejectUnknownMembers(true)))
		ms, err := req.Timestamp.Millis()
		assert.NoError(t, err)
		select {
		case received <- observation{req.ID, ms, at, fields.Seq, fields.Temp}:
		default:
			t.Error("意外的额外上报")
		}
	}
	require.NoError(t, h.server.AddHook(h, nil))
	defer h.server.Close()
	listener := listeners.NewTCP(listeners.Config{ID: "local", Address: "127.0.0.1:0"})
	require.NoError(t, h.server.AddListener(listener))
	require.NoError(t, h.server.Serve())
	f := fixtureForProfile(t, listener.Address(), "json2")
	f.mux.HandleFunc("GET /api/v1/devices/"+f.device.DeviceID, func(w http.ResponseWriter, _ *http.Request) {
		state := map[string]any{"state": "STATE_ONLINE", "changeTime": time.UnixMilli(h.at.Load()).UTC()}
		assert.NoError(t, json.MarshalWrite(w, map[string]any{"name": "devices/" + f.device.DeviceID, "connectivity": state}))
	})
	start := clock.Real().Now().Add(2 * time.Second).UTC().Format(time.RFC3339Nano)
	f.execute(t, ok, append([]string{"run", "--start-at", start, "--run-id", "samples"}, f.args...)...)
	records, err := recordfile.Open(filepath.Join(f.dir, "samples"), false)
	require.NoError(t, err)
	defer records.Close()
	run := records.Runs[0]
	require.NotNil(t, run.Sampling)
	require.True(t, run.Checks["sampling"])
	require.Len(t, received, 2)
	rows := []observation{<-received, <-received}
	uplinks, err := records.Uplinks()
	require.NoError(t, err)
	require.Len(t, uplinks[0].SentMS, 2)
	for i, row := range rows {
		require.Equal(t, int64(i+1), row.seq)
		require.InDelta(t, 20, row.temp, 0)
		require.Equal(t, run.Phases[0].StartMS+run.Sampling.Timings(0)[0].OffsetMS(0)+int64(i)*1000-100, row.ms)
		require.GreaterOrEqual(t, uplinks[0].SentMS[i], row.ms+100)
		require.GreaterOrEqual(t, row.received, uplinks[0].SentMS[i])
	}
	return f, run, rows
}

// 一台本地 MQTT 5 设备发送两条后停止。测试只把代理实际收到的字段写入独立的 TDengine 容器。
func TestVerifyPlannedSamples(t *testing.T) {
	f, run, rows := recordTwo(t)
	writer, cfg := startDatabase(t)
	cfgBody, err := os.ReadFile(f.config)
	require.NoError(t, err)
	cfgBody = fmt.Appendf(cfgBody, "\ntdengine: {endpoints: [%q], user: %q, password: %q}\n",
		cfg.Endpoints[0], cfg.User, cfg.Password)
	require.NoError(t, os.WriteFile(f.config, cfgBody, 0o600))
	series := verify.Series{
		DB: "iot_d90", Tenant: f.product.TenantID, Product: f.product.ProductID, Devices: 1,
		Span: verify.Span{Start: run.StartMS, End: run.EndMS},
	}
	seed := &seedData{writer: writer, series: series, device: f.device.DeviceID}
	regular := make([][]any, 0, len(rows))
	mirror := make([][]any, 0, len(rows))
	traces := make([][]any, 0, len(rows))
	for _, row := range rows {
		envelope := idgen.New()
		mid := idgen.Derive(envelope, 0)
		at, received := time.UnixMilli(row.ms).UTC(), time.UnixMilli(row.received).UTC()
		regular = append(regular, []any{at, row.seq, row.temp})
		mirror = append(mirror, []any{at, idgen.Compact(mid), received, 0, row.seq, row.seq, row.temp})
		traces = append(traces, []any{received, idgen.Compact(envelope), row.id, "thing.property.post", 200, 1, false, nil})
	}
	base := []tdx.Column{{Name: "c_seq", Type: tdx.TypeBigInt}, {Name: "c_temp", Type: tdx.TypeDouble}}
	qualified := append([]tdx.Column{
		{Name: "receive_time", Type: tdx.TypeTimestamp},
		{Name: "source_partition", Type: tdx.TypeInt},
		{Name: "source_seq", Type: tdx.TypeBigInt},
	}, base...)
	record := func(rows [][]any) {
		seed.write(t, "msg_log", "msg", []tdx.Column{
			{Name: "device_message_id", Type: tdx.Varchar(64)},
			{Name: "method", Type: tdx.Varchar(256)},
			{Name: "code", Type: tdx.TypeInt},
			{Name: "event_count", Type: tdx.TypeInt},
			{Name: "duplicate", Type: tdx.TypeBool},
			{Name: "dropped", Type: tdx.Varchar(16000)},
		}, rows)
	}
	// 默认产品只留下异常报文的追踪，这里先写一条与样本无关的失败记录。
	record([][]any{{traces[0][0], compact(idgen.NewString()), "other", "thing.property.post", 6106, 0, false, nil}})
	stable := "prop_" + compact(series.Product)
	seed.write(t, stable, "p", base, regular)
	args := []string{"verify", "uplink", "--run", filepath.Join(f.dir, "samples"), "--wait", "0s", "--config", f.config}
	require.Contains(t, f.execute(t, 3, args...), `"missing":2`)
	seed.write(t, "r"+stable, "rp", qualified, mirror)
	var result verify.Result
	require.NoError(t, json.Unmarshal([]byte(f.execute(t, ok, args...)), &result))
	require.Equal(t, verify.RowCounts{Expected: 2, Actual: 2}, result.RowsByKind["mirror"])
	require.Equal(t, verify.RowCounts{Expected: 2, Actual: 2}, result.RowsByKind["property"])
	require.Equal(t, int64(2), result.Sampling[0].Replied)
	require.Equal(t, int64(2), result.Sampling[0].Mirror)
	require.Zero(t, result.Sampling[1].Planned)
	// 开启调试的产品留有成功追踪，再由追踪推导并核对镜像标识。
	record(traces)
	f.execute(t, ok, args...)
	reader, err := tdengine.Open(t.Context(), cfg, clock.Real())
	require.NoError(t, err)
	defer reader.Close()
	series.Tenant = idgen.NewString()
	for _, qualified := range []bool{false, true} {
		m, err := reader.Measurements(t.Context(), series, qualified)
		require.NoError(t, err)
		require.Empty(t, m)
	}
	mirror[0][1] = compact(idgen.NewString())
	seed.write(t, "r"+stable, "rp", qualified, mirror[:1])
	require.Contains(t, f.execute(t, 3, args...), `"extra":1`)
}
