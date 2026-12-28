//go:build integration

package cli

import (
	"encoding/json/v2"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
)

type responder struct {
	mqtt.HookBase
	observe  func(*mqtt.Client, packets.Packet, alink.Request)
	server   *mqtt.Server
	at       atomic.Int64
	received atomic.Int64
}

func (*responder) ID() string { return "simulator-cli-test" }
func (*responder) Provides(k byte) bool {
	switch k {
	case mqtt.OnConnectAuthenticate, mqtt.OnACLCheck, mqtt.OnSessionEstablished, mqtt.OnPublished:
		return true
	default:
		return false
	}
}
func (*responder) OnConnectAuthenticate(*mqtt.Client, packets.Packet) bool { return true }
func (*responder) OnACLCheck(*mqtt.Client, string, bool) bool              { return true }
func (h *responder) OnSessionEstablished(*mqtt.Client, packets.Packet) {
	h.at.Store(clock.Real().Now().UnixMilli())
}

func (h *responder) OnPublished(c *mqtt.Client, p packets.Packet) {
	if c.Net.Inline {
		return
	}
	info, err := topic.Classify(p.TopicName)
	if err != nil || info.ReplyTopic() == "" {
		return
	}
	req, err := alink.ParseRequest(p.Payload)
	if err != nil || req.NoReply {
		return
	}
	if h.observe != nil {
		h.observe(c, p, req)
	}
	reply, err := alink.EncodeReply(alink.Reply{ID: req.ID, Code: alink.CodeOK})
	if err == nil && h.server.Publish(info.ReplyTopic(), reply, false, 1) == nil {
		h.received.Add(1)
	}
}

func TestRun(t *testing.T) {
	h := &responder{server: mqtt.New(&mqtt.Options{InlineClient: true, Logger: slog.New(slog.DiscardHandler)})}
	require.NoError(t, h.server.AddHook(h, nil))
	defer h.server.Close()
	listener := listeners.NewTCP(listeners.Config{ID: "local", Address: "127.0.0.1:0"})
	require.NoError(t, h.server.AddListener(listener))
	require.NoError(t, h.server.Serve())
	f := newFixture(t, listener.Address())
	f.mux.HandleFunc("GET /api/v1/devices/"+f.device.DeviceID, func(w http.ResponseWriter, _ *http.Request) {
		value := map[string]any{"name": "devices/" + f.device.DeviceID, "connectivity": map[string]any{"state": "STATE_ONLINE", "changeTime": time.UnixMilli(h.at.Load()).UTC()}}
		assert.NoError(t, json.MarshalWrite(w, value))
	})
	start := clock.Real().Now().Add(2 * time.Second).UTC().Format(time.RFC3339Nano)
	out := f.execute(t, ok, append([]string{"run", "--start-at", start, "--run-id", "on"}, f.args...)...)
	var report ledger.Report
	require.NoError(t, json.Unmarshal([]byte(out), &report))
	require.True(t, report.Valid)
	require.Equal(t, int64(2), h.received.Load())
	require.Equal(t, int64(2), report.Total.OK)
	require.Contains(t, f.execute(t, ok, "report", "--run", filepath.Join(f.dir, "on")), `"valid":true`)
}

func TestRunIncomplete(t *testing.T) {
	// 端口已绑定但从不接收连接。建连窗口结束时 SDK 仍未拿到成功的 CONNACK。
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	f := newFixture(t, ln.Addr().String())
	start := clock.Real().Now().Add(2 * time.Second).UTC().Format(time.RFC3339Nano)
	out := f.execute(t, invalid, append([]string{"run", "--start-at", start, "--run-id", "off"}, f.args...)...)
	require.Contains(t, out, `"online":false`)
	require.Contains(t, f.execute(t, invalid, "report", "--run", filepath.Join(f.dir, "off")), `"valid":false`)
}
