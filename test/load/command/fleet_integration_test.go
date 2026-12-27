//go:build integration

package main

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

func brokerClient(t *testing.T, d *devices) (*mqtt.Server, device.Config) {
	t.Helper()
	broker := mqtt.New(&mqtt.Options{InlineClient: true, Logger: slog.New(slog.DiscardHandler)})
	require.NoError(t, broker.AddHook(new(auth.AllowHook), nil))
	t.Cleanup(func() { require.NoError(t, broker.Close()) })
	listener := listeners.NewTCP(listeners.Config{ID: "command", Address: "127.0.0.1:0"})
	require.NoError(t, broker.AddListener(listener))
	require.NoError(t, broker.Serve())
	validator, err := commandModel()
	require.NoError(t, err)
	cfg := device.Config{
		ProductKey: idgen.Compact(idgen.New()), DeviceName: "sensor",
		Credential: device.DeviceSecret(idgen.Compact(idgen.New())), ThingModel: validator,
		Endpoints: []string{"tcp://" + listener.Address()},
	}
	client, err := d.newClient(cfg)
	require.NoError(t, err)
	d.clients = []*device.Client{client}
	return broker, cfg
}

func TestRealMQTTHandlers(t *testing.T) {
	d := devices{clock: clock.Real()}
	broker, cfg := brokerClient(t, &d)
	replies := make(chan []byte, 8)
	type message struct {
		name, id string
		body     []byte
	}
	messages := make([]message, 0, 4)
	for i, m := range []struct {
		kind           topic.Kind
		method, params string
	}{
		{topic.KindPropertySet, "set", `{"v1":12}`},
		{topic.KindService, "slow", `{"n":24}`},
		{topic.KindService, "echo", `{"n":37}`},
	} {
		name := topic.Build(m.kind, cfg.ProductKey, cfg.DeviceName, m.method)
		info, err := topic.Classify(name)
		require.NoError(t, err)
		id := idgen.NewString()
		b, err := alink.EncodeRequest(alink.Request{ID: id, Method: info.Method, Params: []byte(m.params)})
		require.NoError(t, err)
		require.NoError(t, broker.Subscribe(info.ReplyTopic(), i+1, func(_ *mqtt.Client, _ packets.Subscription, p packets.Packet) {
			replies <- bytes.Clone(p.Payload)
		}))
		messages = append(messages, message{name, id, b})
	}
	// 同一指令再次抵达设备，要求重放原应答且不增加实际执行次数。
	messages = append(messages, messages[2])
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var list []alink.Reply
	err := d.online(ctx, func(ctx context.Context) error {
		for _, m := range messages {
			// broker 收到报文时 SDK 可能还没有处理 PUBACK。待发中的同一份应答会合并。
			for d.clients[0].Pending() != 0 {
				if err := waitUntil(ctx, d.clock, d.clock.Now().Add(time.Millisecond)); err != nil {
					return err
				}
			}
			if err := broker.Publish(m.name, m.body, false, 1); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("等待第 %d 条 %s 的应答，已执行 %d 次: %w", len(list)+1, m.name, d.executed.Load(), ctx.Err())
			case raw := <-replies:
				r, err := alink.ParseReply(raw)
				if err != nil {
					return err
				}
				if r.ID != m.id || r.Code != 200 {
					return fmt.Errorf("设备应答不符，响应码 %d", r.Code)
				}
				list = append(list, r)
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.Len(t, list, 4)
	require.JSONEq(t, `{"n":24}`, string(list[1].Data))
	require.JSONEq(t, `{"n":37}`, string(list[2].Data))
	require.Equal(t, list[2], list[3])
	require.Equal(t, int64(3), d.executed.Load())
	require.Zero(t, d.repeated.Load())
}
