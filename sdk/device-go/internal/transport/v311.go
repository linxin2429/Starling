package transport

import (
	"context"
	"errors"
	"math"
	"net"
	"net/url"
	"strings"
	"sync"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/linxin2429/Starling/protocol/alink"
)

type v311 struct {
	connection
	client mqtt.Client
	done   chan struct{}
	once   sync.Once
}

func open311(ctx context.Context, w *wire, c Config) (Conn, error) {
	v := &v311{done: make(chan struct{})}
	v.raw = w
	v.limits = Limits{KeepAlive: c.KeepAlive, Inflight: math.MaxUint16, PacketSize: alink.MaxPayloadBytes}
	receive := c.Receive
	o := mqtt.NewClientOptions().AddBroker(c.Endpoint).SetProtocolVersion(4).
		SetAutoReconnect(false).SetConnectRetry(false).SetCleanSession(true).
		SetClientID(c.ClientID).SetUsername(c.ClientID).SetPassword(c.Password).
		SetKeepAlive(c.KeepAlive).SetPingTimeout(c.KeepAlive).
		SetConnectTimeout(c.ConnectTimeout).SetWriteTimeout(c.PubackTimeout).
		SetCustomOpenConnectionFn(func(*url.URL, mqtt.ClientOptions) (net.Conn, error) { return w, nil }).
		SetConnectionLostHandler(v.lost).
		SetDefaultPublishHandler(func(_ mqtt.Client, m mqtt.Message) { receive(m.Topic(), m.Payload()) })
	if c.WillTopic != "" {
		o.SetBinaryWill(c.WillTopic, c.WillPayload, 1, false)
	}
	v.client = mqtt.NewClient(o)
	token := v.client.Connect()
	err := waitToken(ctx, token)
	if ack, ok := token.(*mqtt.ConnectToken); ok && err != nil {
		if code := ack.ReturnCode(); code > 0 && code <= 5 {
			return nil, &Refused{Code: code}
		}
	}
	if err != nil {
		return nil, err
	}
	return v, nil
}

func (v *v311) lost(_ mqtt.Client, err error) {
	reason := ErrLost
	if err != nil && strings.Contains(err.Error(), "pingresp not received") {
		reason = ErrPing
	}
	v.cause.CompareAndSwap(nil, &Cause{By: "network", Err: reason})
	v.once.Do(func() { close(v.done) })
}

func (v *v311) Done() <-chan struct{} { return v.done }

func (v *v311) Subscribe(ctx context.Context, filters []string) ([]byte, error) {
	m := make(map[string]byte, len(filters))
	for _, s := range filters {
		m[s] = 1
	}
	token := v.client.SubscribeMultiple(m, nil)
	if err := waitToken(ctx, token); err != nil {
		return nil, networkError(err)
	}
	ack, ok := token.(*mqtt.SubscribeToken)
	if !ok || len(ack.Result()) != len(filters) {
		return nil, ErrFrame
	}
	codes := make([]byte, len(filters))
	for i, s := range filters {
		codes[i] = ack.Result()[s]
	}
	return codes, nil
}

func (v *v311) Publish(ctx context.Context, name string, payload []byte, qos byte) (Await, error) {
	token := v.client.Publish(name, qos, false, payload)
	if qos == 0 {
		return nil, waitToken(ctx, token)
	}
	return func(ctx context.Context) (byte, error) {
		err := waitToken(ctx, token)
		if err != nil {
			return 0, networkError(err)
		}
		return 0, nil
	}, nil
}

func waitToken(ctx context.Context, t mqtt.Token) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.Done():
		return t.Error()
	}
}

func (v *v311) Close(graceful bool) error {
	if graceful && v.client.IsConnectionOpen() {
		v.raw.graceful.Store(true)
		v.client.Disconnect(1000)
		v.once.Do(func() { close(v.done) })
	}
	err := v.raw.Close()
	<-v.done
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}
