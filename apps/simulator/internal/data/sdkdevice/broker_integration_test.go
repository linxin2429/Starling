//go:build integration

package sdkdevice

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json/v2"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/dispatch"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/fleet"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/apps/simulator/internal/config"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/instrument"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
)

const testProduct = "demo0001"

type broker struct {
	mqtt.HookBase
	server                  *mqtt.Server
	endpoint                string
	cfg                     config.Config
	leaf                    map[string]tls.Certificate
	mute                    bool
	mu                      sync.Mutex
	accepted                map[string]int64
	events                  []ledger.Connection
	received                map[string][]byte
	repeated, changed, late int
}

func (*broker) ID() string { return "sim-test" }
func (*broker) Provides(k byte) bool {
	switch k {
	case mqtt.OnConnectAuthenticate, mqtt.OnACLCheck, mqtt.OnConnect, mqtt.OnPublish, mqtt.OnPublished:
		return true
	default:
		return false
	}
}
func (*broker) OnConnectAuthenticate(*mqtt.Client, packets.Packet) bool { return true }
func (*broker) OnACLCheck(*mqtt.Client, string, bool) bool              { return true }
func (b *broker) OnConnect(c *mqtt.Client, _ packets.Packet) error {
	// 只缩短服务端的心跳检查窗口。设备仍用原始心跳时间，验证平台先关闭。
	if b.mute {
		c.State.Keepalive = 3
	}
	return nil
}

func (b *broker) OnPublish(c *mqtt.Client, p packets.Packet) (packets.Packet, error) {
	if c.Net.Inline {
		return p, nil
	}
	// 触发帧在 MQTT 确认写出之前先返回解码错误。
	if info, err := topic.Classify(p.TopicName); err == nil && info.Kind == topic.KindUpRaw {
		if f, err := parseFrame(p.Payload); err == nil && f.kind == rawFault {
			b.publish(info.ReplyTopic(), []byte(`{"id":"","code":6801}`))
		}
	}
	return p, packets.CodeSuccessIgnore
}

func (b *broker) OnPublished(c *mqtt.Client, p packets.Packet) {
	if c.Net.Inline {
		return
	}
	info, err := topic.Classify(p.TopicName)
	if err != nil || info.ReplyTopic() == "" {
		return
	}
	if info.Kind == topic.KindUpRaw {
		f, e := parseFrame(p.Payload)
		if e != nil || f.ack == 0 || f.kind == rawFault {
			return
		}
		body := frame{kind: rawAck, id: f.id, body: []byte{0, 200}}.bytes()
		b.publish(info.ReplyTopic(), body)
		return
	}
	r, e := alink.ParseRequest(p.Payload)
	if e != nil || r.NoReply {
		return
	}
	b.mu.Lock()
	if first, ok := b.received[r.ID]; ok {
		b.repeated++
		if !bytes.Equal(first, p.Payload) {
			b.changed++
		}
	} else {
		b.received[r.ID] = bytes.Clone(p.Payload)
	}
	b.mu.Unlock()
	body, e := alink.EncodeReply(alink.Reply{ID: r.ID, Code: 200})
	if e == nil {
		b.publish(info.ReplyTopic(), body)
	}
}

func (b *broker) publish(name string, p []byte) {
	if err := b.server.Publish(name, p, false, 1); err != nil {
		b.mu.Lock()
		b.changed++
		b.mu.Unlock()
	}
}

func (b *broker) Pair(d *provision.Credential) (tls.Certificate, error) {
	return b.leaf[d.DeviceName], nil
}

func (b *broker) tls(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	now := clock.Real().Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fixture"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign,
	}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	require.NoError(t, err)
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root})
	b.cfg.MQTT.CAPath = filepath.Join(t.TempDir(), "root.pem")
	require.NoError(t, os.WriteFile(b.cfg.MQTT.CAPath, pemBytes, 0o600))
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(pemBytes))
	issue := func(n int64, cn string, usage x509.ExtKeyUsage) tls.Certificate {
		k, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, e)
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(n), Subject: pkix.Name{CommonName: cn}, ExtKeyUsage: []x509.ExtKeyUsage{usage},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		}
		der, e := x509.CreateCertificate(rand.Reader, cert, ca, &k.PublicKey, key)
		require.NoError(t, e)
		return tls.Certificate{PrivateKey: k, Certificate: [][]byte{der}}
	}
	b.leaf = map[string]tls.Certificate{}
	for i, name := range []string{"node-0", "node-1", "node-2", "node-3", "binary"} {
		b.leaf[name] = issue(int64(i+10), testProduct+"."+name, x509.ExtKeyUsageClientAuth)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{issue(3, "server", x509.ExtKeyUsageServerAuth)},
		MinVersion:   tls.VersionTLS12, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert,
	}
}

func startBroker(t *testing.T, secure, mute bool) *broker {
	t.Helper()
	b := &broker{cfg: config.Default(), mute: mute, accepted: map[string]int64{}, received: map[string][]byte{}}
	b.server = mqtt.New(&mqtt.Options{InlineClient: true, Logger: slog.New(slog.DiscardHandler)})
	require.NoError(t, b.server.AddHook(b, nil))
	t.Cleanup(func() { require.NoError(t, b.server.Close()) })
	cfg := listeners.Config{ID: "test", Address: "127.0.0.1:0"}
	scheme := "tcp"
	if secure {
		cfg.TLSConfig = b.tls(t)
		scheme = "tls"
	}
	listener := listeners.NewTCP(cfg)
	require.NoError(t, b.server.AddListener(listener))
	require.NoError(t, b.server.Serve())
	b.endpoint = scheme + "://" + listener.Address()
	return b
}

func (b *broker) connection(e ledger.Connection) {
	b.mu.Lock()
	b.events = append(b.events, e)
	b.accepted[e.DeviceID] = e.MS
	b.mu.Unlock()
	if e.Event != "up" {
		return
	}
	if b.mute {
		b.call(e.DeviceID, "slow", idgen.NewString(), []byte(`{"n":2}`))
		return
	}
	if e.DeviceID == "binary" {
		name := topic.Build(topic.KindDownRaw, testProduct, e.DeviceID, "")
		for _, op := range [][]byte{{1, 0}, {3, 1}, {3, 3}} {
			frame := frame{kind: rawRequest, ack: 1, id: idgen.NewString(), body: append(op, []byte(`{"n":3}`)...)}
			b.publish(name, frame.bytes())
		}
		return
	}
	for _, method := range []string{"count", "echo", "set", "get"} {
		params := map[string]string{"count": "{}", "echo": `{"n":2}`, "set": `{"v1":4}`, "get": `["v1"]`}
		id := idgen.NewString()
		b.call(e.DeviceID, method, id, []byte(params[method]))
		if method == "echo" {
			b.call(e.DeviceID, method, id, []byte(params[method]))
		}
	}
}

func (b *broker) call(dn, method, id string, params []byte) {
	kind := topic.KindService
	switch method {
	case "set":
		kind = topic.KindPropertySet
	case "get":
		kind = topic.KindPropertyGet
	}
	name := topic.Build(kind, testProduct, dn, method)
	body, err := alink.EncodeRequest(alink.Request{ID: id, Params: params})
	if err == nil {
		b.publish(name, body)
	}
}

func (b *broker) Send(_ context.Context, r dispatch.Request) (string, string) {
	b.mu.Lock()
	ms := b.accepted[r.DeviceID]
	b.mu.Unlock()
	if clock.Real().Now().UnixMilli()-ms > 2700 {
		b.mu.Lock()
		b.late++
		b.mu.Unlock()
		b.call(r.DeviceID, "echo", idgen.NewString(), []byte(`{"n":4}`))
	}
	return "test", "ok"
}

func (b *broker) ChangeTime(_ context.Context, _, id string) (int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.accepted[id], nil
}

func (b *broker) run(t *testing.T, body string) *fleet.Runner {
	t.Helper()
	s, err := scenario.Parse([]byte("version: 1\nname: trial\nseed: 3\ntenants: [a]\ntargets: [" + b.endpoint + "]\n" + body))
	require.NoError(t, err)
	c := &provision.Catalog{Devices: map[string][]provision.Credential{}}
	for _, d := range s.Demands() {
		product := provision.Product{Key: d.Key, ProductID: idgen.NewString(), TenantID: "tenant", ProductKey: testProduct, Profile: d.Profile}
		c.Meta.Products = append(c.Meta.Products, product)
		c.Devices[product.ProductID] = []provision.Credential{{
			DeviceID: d.Product, DeviceName: d.Product, Auth: d.Auth,
			Secret: idgen.Compact(idgen.New()),
		}}
	}
	clk := clock.Real()
	factory, err := NewFactory(s, &b.cfg, b, clk, 0)
	require.NoError(t, err)
	runner, err := fleet.New(s, c, fleet.Params{ID: "test", Start: clk.Now(), Shard: scenario.Shard{Count: 1}})
	require.NoError(t, err)
	setup := fleet.Setup{API: b, Clock: clk, Factory: factory.Open, Metrics: instrument.New(prometheus.NewRegistry()), Connection: b.connection}
	require.NoError(t, runner.Execute(t.Context(), setup))
	report := runner.Stats.Close()
	if !report.Valid {
		data, e := json.Marshal(report.Checks)
		require.NoError(t, e)
		t.Fatalf("场景无效 %s", data)
	}
	return runner
}

func TestDecodeFailureBeforePuback(t *testing.T) {
	t.Parallel()
	b := startBroker(t, false, false)
	r := b.run(t, `groups:
 - {name: transparent, count: 1, product: binary, profile: raw4}
connect: {rate: 10, margin: 200ms}
load: {rate: 2, mix: {property: 100}}
phases: [{name: steady, duration: 2s, measure: true}, {name: drain, duration: 1s, load_ratio: 0}]
actions:
 - {type: raw_fault, fault: loop, at: steady, duration: 2s, probability: 1, select: {group: transparent}}
`)
	report := r.Stats.Close()
	require.Zero(t, report.Unassigned)
	require.Equal(t, int64(4), report.Anomalies)
	require.Equal(t, int64(4), report.Total.Code6801)
	require.Equal(t, int64(4), report.Total.Results["reply_error"])
	u := &r.Books[0].Uplinks[0]
	require.Empty(t, u.Excluded)
	var rejected uint16
	for _, n := range u.Rejected {
		rejected += n
	}
	require.Equal(t, uint16(4), rejected)
}

func TestPeerUplink(t *testing.T) {
	t.Parallel()
	b := startBroker(t, true, false)
	r := b.run(t, `groups:
 - {name: prop, count: 1, product: node-0, profile: json32, auth: x509, mix: {property: 100}}
 - {name: evt, count: 1, product: node-1, profile: json4, auth: x509, mix: {event: 100}}
 - {name: batch, count: 1, product: node-2, profile: json4, auth: x509, mix: {batch: 100}}
 - {name: supplement, count: 1, product: node-3, profile: json4, auth: x509, mix: {reply: 100}}
 - {name: transparent, count: 1, product: binary, profile: raw4, auth: x509}
connect: {rate: 500, margin: 200ms}
load: {rate: 25, mix: {property: 35, event: 20, batch: 20, reply: 25}, ext_ratio: 1}
phases: [{name: steady, duration: 2s, measure: true}, {name: drain, duration: 1s, load_ratio: 0}]
actions:
 - {type: resend, at: steady, duration: 2s, select: {group: prop}}
 - {type: resend, at: steady, duration: 2s, select: {group: evt}}
 - {type: resend, at: steady, duration: 2s, select: {group: batch}}
`)
	b.mu.Lock()
	defer b.mu.Unlock()
	report := r.Stats.Close()
	require.Zero(t, report.Anomalies)
	require.Equal(t, int64(30), report.Replayed)
	// 第四组只提交补足的 property/set_reply，也要按实际写出时间计入确认时延。
	require.NotEmpty(t, report.Groups[3].Commit)
	require.Zero(t, b.changed)
	require.Equal(t, 30, b.repeated)
	require.Len(t, r.Books[4].Downlinks, 3)
	for _, d := range r.Books[:4] {
		require.Len(t, d.Downlinks, 4)
		for _, row := range d.Downlinks {
			require.Equal(t, 1, row.Executed, "%+v", row)
		}
	}
}

func TestMuteStaysUntilBrokerTimeout(t *testing.T) {
	t.Parallel()
	b := startBroker(t, false, true)
	r := b.run(t, `groups:
 - {name: five, count: 1, product: node-0, profile: json4}
 - {name: legacy, count: 1, product: node-1, profile: json4, mqtt: "3.1.1"}
connect: {rate: 500, margin: 100ms}
downlink: {rate: 4, mix: {service_sync: 100}}
phases: [{name: steady, duration: 9s, measure: true}]
actions:
 - {type: disconnect, at: steady, mode: mute, hold: never, select: {group: five}}
 - {type: disconnect, at: steady, mode: mute, hold: never, select: {group: legacy}}
`)
	b.mu.Lock()
	defer b.mu.Unlock()
	require.Zero(t, r.Stats.Close().Anomalies)
	require.Greater(t, b.late, 0)
	require.Len(t, b.events, 4)
	for _, e := range b.events[2:] {
		require.Equal(t, "down", e.Event)
		require.Equal(t, "mute", e.Mode)
		require.Equal(t, "server", e.ClosedBy)
		require.GreaterOrEqual(t, e.MS-b.events[1].MS, int64(5500))
	}
	for _, book := range r.Books {
		require.Len(t, book.Downlinks, 1)
		for _, d := range book.Downlinks {
			require.Equal(t, 1, d.Executed)
			require.Equal(t, 200, d.Code)
		}
	}
}
