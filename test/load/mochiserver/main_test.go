package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/protocol/alink"
)

func TestResponse(t *testing.T) {
	const prefix = "/sys/abcdefgh/check/thing/"
	for _, name := range []string{"property/post", "event/sample/post", "batch/post"} {
		key := prefix + name
		b, err := alink.EncodeRequest(alink.Request{ID: "id", Params: []byte("{}")})
		require.NoError(t, err)
		response, p := reply(key, b)
		require.Equal(t, key+"_reply", response)
		result, e := alink.ParseReply(p)
		require.NoError(t, e)
		require.Equal(t, alink.CodeOK, result.Code)
		require.Equal(t, "id", result.ID)
	}
	name, p := reply(prefix+"model/up_raw", assets.BusyFrame(3))
	require.Equal(t, prefix+"model/up_raw_reply", name)
	require.Equal(t, []byte{1, 6, 0, 12}, p[:4])
	require.Equal(t, byte(200), p[len(p)-1])
	for _, name := range []string{"", "", "property/post", "model/up_raw"} {
		topic, payload := reply(prefix+name, nil)
		require.Empty(t, topic)
		require.Empty(t, payload)
	}
	b, err := alink.EncodeRequest(alink.Request{ID: "id", Params: []byte("{}"), NoReply: true})
	require.NoError(t, err)
	_, body := reply(prefix+"property/post", b)
	require.Empty(t, body)
}

func TestHook(t *testing.T) {
	clk := clock.NewFake(time.UnixMilli(5000))
	h := hook{clk: clk}
	require.True(t, h.Provides(mqtt.OnPublished))
	require.False(t, h.Provides(mqtt.OnPacketRead))
	client := &mqtt.Client{ID: "abcdefgh.check"}
	h.OnSessionEstablished(client, packets.Packet{})
	require.True(t, h.OnConnectAuthenticate(client, packets.Packet{}))
	require.True(t, h.OnACLCheck(client, "", true))
	_, err := h.OnPublish(client, packets.Packet{})
	require.ErrorIs(t, err, packets.CodeSuccessIgnore)
	h.OnPublished(client, packets.Packet{})
	client.Net.Inline = true
	_, err = h.OnPublish(client, packets.Packet{})
	require.NoError(t, err)
	h.OnPublished(client, packets.Packet{})
	for id, want := range map[string]int{"check": 200, "not": 404} {
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		r.SetPathValue("id", id)
		h.device(w, r)
		require.Equal(t, want, w.Code)
	}
}

func TestServe(t *testing.T) {
	logger, _, err := log.New(log.Config{}, io.Discard)
	require.NoError(t, err)
	o := options{
		mqtt: "127.0.0.1:0", http: "127.0.0.1:0", dir: filepath.Join(t.TempDir(), "fixtures"),
		devices: 20, rate: 5, connect: 10, duration: time.Minute, hold: time.Second,
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, logger, o) }()
	require.Eventually(t, func() bool { _, e := os.Stat(filepath.Join(o.dir, "config.yaml")); return e == nil }, 3*time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	info, err := os.Stat(filepath.Join(o.dir, "devices.jsonl"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	require.Error(t, fixture(o))
	o.devices = 0
	require.Error(t, fixture(o))
	o.mqtt = "0.0.0.0:0"
	require.Error(t, serve(t.Context(), logger, o))
}

func TestCapacityFixture(t *testing.T) {
	opts, err := parse([]string{"--duration", "10m", "--hold", "2m", "--reconnect-over", "2m"})
	require.NoError(t, err)
	specs, actions, counts := groups(opts)
	require.Len(t, specs, 6)
	require.Len(t, actions, 6)
	require.Equal(t, map[string]int{"json4": 25000, "json8": 25000, "json16": 25000, "json32": 15000, "raw4": 10000}, counts)
	for _, a := range actions {
		require.Equal(t, "steady+3m20s", a["at"])
		require.Equal(t, map[string]string{"min": "2m0s", "max": "4m0s"}, a["hold"])
	}
	opts.hold = 0
	require.Error(t, fixture(opts))
	opts.devices = 1
	_, actions, _ = groups(opts)
	require.Empty(t, actions)
	_, err = parse([]string{"--duration", "bad"})
	require.Error(t, err)
}
