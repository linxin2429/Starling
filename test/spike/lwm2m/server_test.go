package lwm2m

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	piondtls "github.com/pion/dtls/v3"
	"github.com/plgd-dev/go-coap/v3/dtls"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/plgd-dev/go-coap/v3/options"
	"github.com/plgd-dev/go-coap/v3/udp"
	udpClient "github.com/plgd-dev/go-coap/v3/udp/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

const (
	waitFor = 5 * time.Second
	tick    = 10 * time.Millisecond
)

// events 是线程安全的事件收集器。
type events struct {
	mu   sync.Mutex
	list []Event
}

func (e *events) add(ev Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.list = append(e.list, ev)
}

func (e *events) of(t EventType) []Event {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []Event
	for i := range e.list {
		if e.list[i].Type == t {
			out = append(out, e.list[i])
		}
	}
	return out
}

type testServer struct {
	srv *Server
	ev  *events
	psk *MemoryPSKStore
	clk clock.Clock
}

// newTestServer 启动进程内服务端（UDP + DTLS，回环地址随机端口）。
func newTestServer(t *testing.T, clk clock.Clock, mutate ...func(*Config)) *testServer {
	t.Helper()
	ts := &testServer{ev: &events{}, psk: NewMemoryPSKStore(), clk: clk}
	cfg := Config{
		UDPAddr:              "127.0.0.1:0",
		DTLSAddr:             "127.0.0.1:0",
		PSK:                  ts.psk,
		DTLSHandshakeTimeout: 2 * time.Second,
		SweepInterval:        time.Second,
		OnEvent:              ts.ev.add,
	}
	for _, m := range mutate {
		m(&cfg)
	}
	srv, err := Listen(cfg, clk, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	ts.srv = srv
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	return ts
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	t.Cleanup(cancel)
	return ctx
}

// observer 是设备端记录的一个观察者。
type observer struct {
	conn   mux.Conn
	token  message.Token
	path   Path
	format ContentFormat
	seq    uint32
}

// fakeDevice 是基于 go-coap 客户端的最小 LwM2M 设备，用于进程内验证服务端行为。
type fakeDevice struct {
	conn *udpClient.Conn

	mu         sync.Mutex
	values     map[Path]Value
	readOnly   map[Path]bool
	executable map[Path]bool
	executed   []string
	attrs      []string
	observers  map[string]*observer
	location   string
}

func newFakeDevice() *fakeDevice {
	return &fakeDevice{
		values: map[Path]Value{
			MustPath(3, 0, 0):  StringValue("Fake Vendor"),
			MustPath(3, 0, 9):  IntValue(80),
			MustPath(3, 0, 13): IntValue(1000),
			MustPath(3, 0, 14): StringValue("+00:00"),
		},
		readOnly:   map[Path]bool{MustPath(3, 0, 0): true},
		executable: map[Path]bool{MustPath(3, 0, 4): true},
		observers:  map[string]*observer{},
	}
}

func (d *fakeDevice) dialUDP(t *testing.T, addr net.Addr) {
	t.Helper()
	cc, err := udp.Dial(addr.String(), options.WithMux(d.router()), options.WithErrors(func(error) {}))
	require.NoError(t, err)
	d.conn = cc
	t.Cleanup(func() { _ = cc.Close() })
}

// dialDTLS 用 PSK 建立 DTLS 连接。先在限定时间内完成握手再交给 go-coap：go-coap 的 dtls.Dial 不等待握手，
// 而 PSK 错误时服务端静默丢弃 Finished，客户端握手没有超时会一直重传。
func (d *fakeDevice) dialDTLS(t *testing.T, addr net.Addr, identity string, key []byte) error {
	t.Helper()
	raddr, err := net.ResolveUDPAddr("udp", addr.String())
	require.NoError(t, err)
	pc, err := piondtls.DialWithOptions("udp", raddr,
		piondtls.WithPSK(func([]byte) ([]byte, error) { return key, nil }),
		piondtls.WithPSKIdentityHint([]byte(identity)),
		piondtls.WithCipherSuites(piondtls.TLS_PSK_WITH_AES_128_CCM_8),
	)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := pc.HandshakeContext(ctx); err != nil {
		_ = pc.Close()
		return err
	}
	//nolint:staticcheck // 与服务端使用同一 pion/dtls 主版本。
	cc := dtls.Client(pc, options.WithMux(d.router()), options.WithErrors(func(error) {}))
	d.conn = cc
	t.Cleanup(func() { _ = cc.Close() })
	return nil
}

func (d *fakeDevice) router() *mux.Router {
	r := mux.NewRouter()
	r.SetErrorHandler(func(error) {})
	r.DefaultHandleFunc(d.serve)
	return r
}

func (d *fakeDevice) recordsUnder(p Path) []Record {
	var out []Record
	for path, v := range d.values {
		if path.HasPrefix(p) {
			out = append(out, Record{Path: path, Value: v})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path.String() < out[j].Path.String() })
	return out
}

func (d *fakeDevice) serve(w mux.ResponseWriter, r *mux.Message) {
	respond := func(c codes.Code) { _ = w.SetResponse(c, message.TextPlain, nil) }
	raw, err := r.Path()
	if err != nil {
		respond(codes.BadRequest)
		return
	}
	p, err := ParsePath(raw)
	if err != nil {
		respond(codes.BadRequest)
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch r.Code() {
	case codes.GET:
		d.handleGet(w, r, p)
	case codes.PUT:
		if qs, qerr := r.Queries(); qerr == nil && len(qs) > 0 {
			d.attrs = append(d.attrs, qs...)
			respond(codes.Changed)
			return
		}
		respond(d.write(r, p))
	case codes.POST:
		if p.Depth() == 3 {
			if !d.executable[p] {
				respond(codes.MethodNotAllowed)
				return
			}
			args := ""
			if r.Body() != nil {
				b, _ := io.ReadAll(r.Body())
				args = string(b)
			}
			d.executed = append(d.executed, p.String()+"!"+args)
			respond(codes.Changed)
			return
		}
		respond(d.write(r, p))
	default:
		respond(codes.MethodNotAllowed)
	}
}

func (d *fakeDevice) handleGet(w mux.ResponseWriter, r *mux.Message, p Path) {
	accept := FormatTLV
	if a, err := r.Accept(); err == nil {
		accept = ContentFormat(a)
	}
	recs := d.recordsUnder(p)
	if len(recs) == 0 {
		_ = w.SetResponse(codes.NotFound, message.TextPlain, nil)
		return
	}
	if accept == FormatLinkFormat {
		links := make([]string, 0, len(recs))
		for i := range recs {
			links = append(links, "<"+recs[i].Path.String()+">")
		}
		_ = w.SetResponse(codes.Content, message.AppLinkFormat, strings.NewReader(strings.Join(links, ",")))
		return
	}
	payload, err := Encode(accept, p, recs)
	if err != nil {
		_ = w.SetResponse(codes.NotAcceptable, message.TextPlain, nil)
		return
	}
	_ = w.SetResponse(codes.Content, message.MediaType(accept), bytes.NewReader(payload))
	obs, err := r.Observe()
	switch {
	case err == nil && obs == 0:
		o := &observer{conn: w.Conn(), token: r.Token(), path: p, format: accept, seq: 1}
		d.observers[p.String()] = o
		w.Message().SetObserve(o.seq)
	case err == nil && obs == 1:
		delete(d.observers, p.String())
	}
}

func (d *fakeDevice) write(r *mux.Message, p Path) codes.Code {
	if d.readOnly[p] {
		return codes.MethodNotAllowed
	}
	cf, err := r.ContentFormat()
	if err != nil || r.Body() == nil {
		return codes.BadRequest
	}
	body, err := io.ReadAll(r.Body())
	if err != nil {
		return codes.BadRequest
	}
	recs, err := Decode(ContentFormat(cf), p, body)
	if err != nil {
		return codes.BadRequest
	}
	for i := range recs {
		d.values[recs[i].Path] = recs[i].Value
	}
	return codes.Changed
}

// set 修改资源值并向观察该路径（或其上级）的服务端发送通知。
func (d *fakeDevice) set(ctx context.Context, t *testing.T, p Path, v Value) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.values[p] = v
	for _, o := range d.observers {
		if !p.HasPrefix(o.path) {
			continue
		}
		payload, err := Encode(o.format, o.path, d.recordsUnder(o.path))
		require.NoError(t, err)
		o.seq++
		m := o.conn.AcquireMessage(ctx)
		m.SetCode(codes.Content)
		m.SetToken(o.token)
		m.SetObserve(o.seq)
		m.SetContentFormat(message.MediaType(o.format))
		m.SetBody(bytes.NewReader(payload))
		require.NoError(t, o.conn.WriteMessage(m))
		o.conn.ReleaseMessage(m)
	}
}

func (d *fakeDevice) observerCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.observers)
}

// register 发送 Register，返回响应码与 Location-Path。
func (d *fakeDevice) register(t *testing.T, queries ...string) codes.Code {
	t.Helper()
	opts := make(message.Options, 0, len(queries))
	for _, q := range queries {
		opts = append(opts, message.Option{ID: message.URIQuery, Value: []byte(q)})
	}
	resp, err := d.conn.Post(ctxT(t), "/rd", message.AppLinkFormat,
		strings.NewReader(`</>;rt="oma.lwm2m",</1/0>,</3>;ver=1.1,</3/0>`), opts...)
	require.NoError(t, err)
	defer d.conn.ReleaseMessage(resp)
	if resp.Code() == codes.Created {
		loc, err := resp.Options().LocationPath()
		require.NoError(t, err)
		d.location = loc
	}
	return resp.Code()
}

// update 发送 Update（POST /rd/{id}），返回响应码。
func (d *fakeDevice) update(t *testing.T, location, payload string, queries ...string) codes.Code {
	t.Helper()
	opts := make(message.Options, 0, len(queries))
	for _, q := range queries {
		opts = append(opts, message.Option{ID: message.URIQuery, Value: []byte(q)})
	}
	var body io.ReadSeeker
	if payload != "" {
		body = strings.NewReader(payload)
	}
	resp, err := d.conn.Post(ctxT(t), location, message.AppLinkFormat, body, opts...)
	require.NoError(t, err)
	defer d.conn.ReleaseMessage(resp)
	return resp.Code()
}

func (d *fakeDevice) deregister(t *testing.T, location string) codes.Code {
	t.Helper()
	resp, err := d.conn.Delete(ctxT(t), location)
	require.NoError(t, err)
	defer d.conn.ReleaseMessage(resp)
	return resp.Code()
}

func TestServerRegistrationLifecycle(t *testing.T) {
	ts := newTestServer(t, clock.Real())
	dev := newFakeDevice()
	dev.dialUDP(t, ts.srv.UDPAddr())

	require.Equal(t, codes.Created, dev.register(t, "ep=dev-1", "lt=60", "lwm2m=1.1", "b=U", "Q"))
	require.True(t, strings.HasPrefix(dev.location, "/rd/"), dev.location)
	reg, ok := ts.srv.Registry().ByEndpoint("dev-1")
	require.True(t, ok)
	assert.Equal(t, "/rd/"+reg.ID, dev.location)
	assert.Equal(t, 60*time.Second, reg.Lifetime)
	assert.Equal(t, "1.1", reg.Version)
	assert.True(t, reg.QueueMode)
	assert.Equal(t, map[uint16]string{3: "1.1"}, reg.ObjectVersions)
	assert.True(t, reg.HasObject(MustPath(3, 0)))
	require.Len(t, ts.ev.of(EventRegistered), 1)

	assert.Equal(t, codes.Changed, dev.update(t, dev.location, "", "lt=120", "b=UQ", "sms=123"))
	reg, _ = ts.srv.Registry().ByEndpoint("dev-1")
	assert.Equal(t, 120*time.Second, reg.Lifetime)
	assert.Equal(t, "UQ", reg.Binding)
	assert.Equal(t, "123", reg.SMSNumber)
	assert.Equal(t, codes.Changed, dev.update(t, dev.location, "</3/0>,</5/0>"))
	reg, _ = ts.srv.Registry().ByEndpoint("dev-1")
	assert.True(t, reg.HasObject(MustPath(5, 0)))
	require.Len(t, ts.ev.of(EventUpdated), 2)

	assert.Equal(t, codes.BadRequest, dev.update(t, dev.location, "", "lt=0"))
	assert.Equal(t, codes.BadRequest, dev.update(t, dev.location, "not-a-link"))
	assert.Equal(t, codes.NotFound, dev.update(t, "/rd/unknown", ""))

	// 重新注册替换旧注册。
	old := dev.location
	require.Equal(t, codes.Created, dev.register(t, "ep=dev-1"))
	assert.NotEqual(t, old, dev.location)
	require.Len(t, ts.ev.of(EventReplaced), 1)
	assert.Equal(t, codes.NotFound, dev.deregister(t, old))

	assert.Equal(t, codes.Deleted, dev.deregister(t, dev.location))
	require.Len(t, ts.ev.of(EventDeregistered), 1)
	_, ok = ts.srv.Registry().ByEndpoint("dev-1")
	assert.False(t, ok)
}

func TestServerRegisterValidation(t *testing.T) {
	ts := newTestServer(t, clock.Real())
	dev := newFakeDevice()
	dev.dialUDP(t, ts.srv.UDPAddr())
	tests := []struct {
		name    string
		queries []string
		want    codes.Code
	}{
		{"missing-ep", []string{"lt=60"}, codes.BadRequest},
		{"bad-lt", []string{"ep=x", "lt=abc"}, codes.BadRequest},
		{"zero-lt", []string{"ep=x", "lt=0"}, codes.BadRequest},
		{"defaults", []string{"ep=x"}, codes.Created},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, dev.register(t, tt.queries...))
		})
	}
	reg, ok := ts.srv.Registry().ByEndpoint("x")
	require.True(t, ok)
	assert.Equal(t, DefaultLifetime, reg.Lifetime)
	assert.Equal(t, DefaultBinding, reg.Binding)
	assert.Equal(t, DefaultVersion, reg.Version)

	resp, err := dev.conn.Get(ctxT(t), "/rd")
	require.NoError(t, err)
	assert.Equal(t, codes.MethodNotAllowed, resp.Code())
	resp, err = dev.conn.Put(ctxT(t), "/rd/"+reg.ID, message.TextPlain, strings.NewReader("x"))
	require.NoError(t, err)
	assert.Equal(t, codes.MethodNotAllowed, resp.Code())
	resp, err = dev.conn.Get(ctxT(t), "/other")
	require.NoError(t, err)
	assert.Equal(t, codes.NotFound, resp.Code())
	resp, err = dev.conn.Post(ctxT(t), "/rd", message.AppLinkFormat, strings.NewReader("bad"),
		message.Option{ID: message.URIQuery, Value: []byte("ep=y")})
	require.NoError(t, err)
	assert.Equal(t, codes.BadRequest, resp.Code())
}

func TestServerDeviceOperations(t *testing.T) {
	ts := newTestServer(t, clock.Real())
	dev := newFakeDevice()
	dev.dialUDP(t, ts.srv.UDPAddr())
	require.Equal(t, codes.Created, dev.register(t, "ep=dev-ops"))
	ctx := ctxT(t)

	t.Run("read", func(t *testing.T) {
		for _, f := range []ContentFormat{FormatText, FormatTLV, FormatSenMLJSON, FormatSenMLCBOR} {
			c, err := ts.srv.Read(ctx, "dev-ops", MustPath(3, 0, 0), f)
			require.NoError(t, err, f.String())
			v, ok := c.Value(MustPath(3, 0, 0))
			require.True(t, ok)
			assert.Equal(t, "Fake Vendor", v.AsString())
		}
		c, err := ts.srv.Read(ctx, "dev-ops", MustPath(3, 0), FormatSenMLCBOR)
		require.NoError(t, err)
		assert.Len(t, c.Records, 4)
		_, ok := c.Value(MustPath(3, 0, 99))
		assert.False(t, ok)
	})
	t.Run("read-errors", func(t *testing.T) {
		_, err := ts.srv.Read(ctx, "dev-ops", MustPath(4, 0), FormatTLV)
		assert.True(t, errorx.IsCode(err, errorx.CodeNotFound), "%v", err)
		_, err = ts.srv.Read(ctx, "dev-ops", MustPath(3, 0), FormatText)
		assert.True(t, errorx.IsCode(err, errorx.CodeUnimplemented), "%v", err)
		_, err = ts.srv.Read(ctx, "nobody", MustPath(3, 0), FormatTLV)
		assert.True(t, errorx.IsReason(err, ReasonRegistrationNotFound), "%v", err)
	})
	t.Run("discover", func(t *testing.T) {
		links, err := ts.srv.Discover(ctx, "dev-ops", MustPath(3, 0))
		require.NoError(t, err)
		assert.Len(t, links, 4)
	})
	t.Run("write", func(t *testing.T) {
		p := MustPath(3, 0, 14)
		require.NoError(t, ts.srv.Write(ctx, "dev-ops", p, FormatTLV,
			[]Record{{Path: p, Value: StringValue("+08:00")}}, WriteReplace))
		require.NoError(t, ts.srv.Write(ctx, "dev-ops", MustPath(3, 0), FormatSenMLJSON,
			[]Record{{Path: MustPath(3, 0, 9), Value: IntValue(50)}}, WritePartialUpdate))
		c, err := ts.srv.Read(ctx, "dev-ops", MustPath(3, 0), FormatSenMLJSON)
		require.NoError(t, err)
		v, _ := c.Value(p)
		assert.Equal(t, "+08:00", v.AsString())
		v, _ = c.Value(MustPath(3, 0, 9))
		assert.Equal(t, IntValue(50), v)

		err = ts.srv.Write(ctx, "dev-ops", MustPath(3, 0, 0), FormatText,
			[]Record{{Path: MustPath(3, 0, 0), Value: StringValue("x")}}, WriteReplace)
		assert.True(t, errorx.IsCode(err, errorx.CodeFailedPrecondition), "%v", err)
		err = ts.srv.Write(ctx, "dev-ops", p, FormatText, []Record{{Path: p, Value: StringValue("x")}}, WritePartialUpdate)
		assert.True(t, errorx.IsReason(err, ReasonInvalidPath), "%v", err)
		err = ts.srv.Write(ctx, "dev-ops", p, FormatLwM2MJSON, nil, WriteReplace)
		assert.True(t, errorx.IsCode(err, errorx.CodeUnimplemented), "%v", err)
		err = ts.srv.Write(ctx, "nobody", p, FormatText, []Record{{Path: p, Value: StringValue("x")}}, WriteReplace)
		assert.True(t, errorx.IsCode(err, errorx.CodeNotFound), "%v", err)
	})
	t.Run("write-attributes", func(t *testing.T) {
		require.NoError(t, ts.srv.WriteAttributes(ctx, "dev-ops", MustPath(3, 0, 13), "pmin=1", "pmax=5"))
		dev.mu.Lock()
		assert.Equal(t, []string{"pmin=1", "pmax=5"}, dev.attrs)
		dev.mu.Unlock()
		err := ts.srv.WriteAttributes(ctx, "nobody", MustPath(3, 0, 13), "pmin=1")
		assert.True(t, errorx.IsCode(err, errorx.CodeNotFound))
		err = ts.srv.WriteAttributes(ctx, "dev-ops", MustPath(3, 0, 13), strings.Repeat("x", 256))
		require.Error(t, err, "Uri-Query 最长 255 字节")
	})
	t.Run("execute", func(t *testing.T) {
		require.NoError(t, ts.srv.Execute(ctx, "dev-ops", MustPath(3, 0, 4), ""))
		require.NoError(t, ts.srv.Execute(ctx, "dev-ops", MustPath(3, 0, 4), "0='now'"))
		dev.mu.Lock()
		assert.Equal(t, []string{"/3/0/4!", "/3/0/4!0='now'"}, dev.executed)
		dev.mu.Unlock()
		err := ts.srv.Execute(ctx, "dev-ops", MustPath(3, 0, 0), "")
		assert.True(t, errorx.IsCode(err, errorx.CodeFailedPrecondition), "%v", err)
		err = ts.srv.Execute(ctx, "dev-ops", MustPath(3, 0), "")
		assert.True(t, errorx.IsReason(err, ReasonInvalidPath), "%v", err)
		err = ts.srv.Execute(ctx, "nobody", MustPath(3, 0, 4), "")
		assert.True(t, errorx.IsCode(err, errorx.CodeNotFound))
	})
	t.Run("observe", func(t *testing.T) {
		var mu sync.Mutex
		var got []Notification
		obs, err := ts.srv.Observe(ctx, "dev-ops", MustPath(3, 0, 13), FormatSenMLCBOR, func(n Notification) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, n)
		})
		require.NoError(t, err)
		require.Equal(t, 1, dev.observerCount())
		dev.set(ctx, t, MustPath(3, 0, 13), IntValue(1001))
		dev.set(ctx, t, MustPath(3, 0, 13), IntValue(1002))
		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(got) == 3
		}, waitFor, tick)
		mu.Lock()
		for i, n := range got {
			require.NoError(t, n.Err)
			v, ok := n.Content.Value(MustPath(3, 0, 13))
			require.True(t, ok)
			assert.Equal(t, IntValue(int64(1000+i)), v)
		}
		mu.Unlock()
		require.NoError(t, obs.Cancel(ctx))
		require.NoError(t, obs.Cancel(ctx), "重复取消无副作用")
		assert.Equal(t, 0, dev.observerCount())

		_, err = ts.srv.Observe(ctx, "dev-ops", MustPath(9, 0), FormatTLV, func(Notification) {})
		require.Error(t, err)
		_, err = ts.srv.Observe(ctx, "nobody", MustPath(3, 0), FormatTLV, func(Notification) {})
		assert.True(t, errorx.IsCode(err, errorx.CodeNotFound))
	})
	t.Run("timeout", func(t *testing.T) {
		short, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := ts.srv.Read(short, "dev-ops", MustPath(3, 0, 0), FormatText)
		require.Error(t, err)
		assert.True(t, errorx.IsReason(err, ReasonDeviceUnreachable), "%v", err)
	})
}

// TestServerReconnectAfterInactivity 验证 UDP 连接因不活跃被关闭后，下行按注册地址重建连接。
func TestServerReconnectAfterInactivity(t *testing.T) {
	ts := newTestServer(t, clock.Real())
	dev := newFakeDevice()
	dev.dialUDP(t, ts.srv.UDPAddr())
	require.Equal(t, codes.Created, dev.register(t, "ep=dev-idle"))
	reg, _ := ts.srv.Registry().ByEndpoint("dev-idle")
	ts.srv.mu.Lock()
	first, ok := ts.srv.sessions[reg.ID].conn.(*udpClient.Conn)
	ts.srv.mu.Unlock()
	require.True(t, ok)
	obs, err := ts.srv.Observe(ctxT(t), "dev-idle", MustPath(3, 0, 13), FormatTLV, func(Notification) {})
	require.NoError(t, err)
	// 只推进原连接的空闲检查，重建后的首次读写仍使用正常超时。
	require.False(t, isClosed(first.Done()))
	first.InactivityMonitor().CheckInactivity(ts.clk.Now().Add(ts.srv.cfg.InactivityTimeout+time.Second), first)
	require.Eventually(t, func() bool { return isClosed(first.Done()) }, 3*waitFor, tick, "原连接应因不活跃被关闭")

	c, err := ts.srv.Read(ctxT(t), "dev-idle", MustPath(3, 0, 0), FormatText)
	require.NoError(t, err)
	v, _ := c.Value(MustPath(3, 0, 0))
	assert.Equal(t, "Fake Vendor", v.AsString())
	// 原连接上的观察随连接重建失效：Done 关闭，需要重新建立。
	assert.True(t, isClosed(obs.Done()), "UDP 连接重建后原观察应结束")
	ts.srv.mu.Lock()
	assert.Empty(t, ts.srv.observations)
	ts.srv.mu.Unlock()
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// TestServerObservationsEndWithRegistration 验证观察与注册绑定：注销、过期、同一 endpoint 重新注册
// 或下行连接变化后，观察结束并向设备发送取消。
func TestServerObservationsEndWithRegistration(t *testing.T) {
	tests := []struct {
		name       string
		invalidate func(t *testing.T, ts *testServer, clk *clock.Fake, dev *fakeDevice)
		wantEvent  EventType
	}{
		{"deregister", func(t *testing.T, _ *testServer, _ *clock.Fake, dev *fakeDevice) {
			require.Equal(t, codes.Deleted, dev.deregister(t, dev.location))
		}, EventDeregistered},
		{"re-register", func(t *testing.T, _ *testServer, _ *clock.Fake, dev *fakeDevice) {
			require.Equal(t, codes.Created, dev.register(t, "ep=dev-obs", "lt=60"))
		}, EventReplaced},
		{"expired", func(t *testing.T, ts *testServer, clk *clock.Fake, _ *fakeDevice) {
			t.Helper()
			// 后台清理协程的 ticker 也可能先完成清理，这里只负责推进时间并补一次清理。
			clk.Advance(2 * time.Minute)
			ts.srv.SweepExpired(ctxT(t))
		}, EventExpired},
		{"connection-changed", func(t *testing.T, ts *testServer, _ *clock.Fake, dev *fakeDevice) {
			// 设备换了源地址（新连接）后用同一注册更新：旧连接上的观察失效。
			moved := newFakeDevice()
			moved.dialUDP(t, ts.srv.UDPAddr())
			require.Equal(t, codes.Changed, moved.update(t, dev.location, ""))
		}, EventUpdated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
			ts := newTestServer(t, clk)
			dev := newFakeDevice()
			dev.dialUDP(t, ts.srv.UDPAddr())
			require.Equal(t, codes.Created, dev.register(t, "ep=dev-obs", "lt=60"))
			obs, err := ts.srv.Observe(ctxT(t), "dev-obs", MustPath(3, 0, 13), FormatTLV, func(Notification) {})
			require.NoError(t, err)
			require.Equal(t, 1, dev.observerCount())

			tt.invalidate(t, ts, clk, dev)
			require.Eventually(t, func() bool { return len(ts.ev.of(tt.wantEvent)) == 1 }, waitFor, tick)
			require.Eventually(t, func() bool { return isClosed(obs.Done()) }, waitFor, tick)
			require.Eventually(t, func() bool { return dev.observerCount() == 0 }, waitFor, tick,
				"服务端应向设备异步发送取消观察")
			require.NoError(t, obs.Cancel(ctxT(t)), "已结束的观察再次取消无副作用")
			ts.srv.mu.Lock()
			assert.Empty(t, ts.srv.observations)
			ts.srv.mu.Unlock()
		})
	}
}

// TestServerObservationDropsStaleNotifications 验证已结束的观察不再回调：结束后设备继续发送的通知被丢弃。
func TestServerObservationDropsStaleNotifications(t *testing.T) {
	ts := newTestServer(t, clock.Real())
	dev := newFakeDevice()
	dev.dialUDP(t, ts.srv.UDPAddr())
	require.Equal(t, codes.Created, dev.register(t, "ep=dev-stale"))
	ctx := ctxT(t)

	var mu sync.Mutex
	counts := map[string]int{}
	observe := func(p Path) *Observation {
		o, err := ts.srv.Observe(ctx, "dev-stale", p, FormatSenMLJSON, func(Notification) {
			mu.Lock()
			defer mu.Unlock()
			counts[p.String()]++
		})
		require.NoError(t, err)
		return o
	}
	count := func(p Path) int {
		mu.Lock()
		defer mu.Unlock()
		return counts[p.String()]
	}
	stale := observe(MustPath(3, 0, 13))
	live := observe(MustPath(3, 0))
	require.Eventually(t, func() bool { return count(MustPath(3, 0, 13)) == 1 && count(MustPath(3, 0)) == 1 }, waitFor, tick)

	// 只在本地结束（模拟注册失效后、取消到达设备前的窗口），设备仍会向两个观察发送通知。
	stale.end()
	dev.set(ctx, t, MustPath(3, 0, 13), IntValue(1001))
	dev.set(ctx, t, MustPath(3, 0, 13), IntValue(1002))
	// 第二次 set 的通知到达 live 时，第一次 set 发给 stale 的通知已先被处理。
	require.Eventually(t, func() bool { return count(MustPath(3, 0)) == 3 }, waitFor, tick)
	assert.Equal(t, 1, count(MustPath(3, 0, 13)), "已结束的观察不应再回调")
	require.NoError(t, live.Cancel(ctx))
}

// TestServerRunExitsWhenListenerClosed 验证监听被外部关闭、Serve 在 ctx 未取消时返回后，Run 会退出并返回错误。
func TestServerRunExitsWhenListenerClosed(t *testing.T) {
	tests := []struct {
		name  string
		cfg   Config
		close func(*Server)
	}{
		{"udp", Config{UDPAddr: "127.0.0.1:0"}, func(s *Server) { _ = s.udpLn.Close() }},
		{"dtls", Config{DTLSAddr: "127.0.0.1:0", PSK: NewMemoryPSKStore()}, func(s *Server) { _ = s.dtlsLn.Close() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, err := Listen(tt.cfg, clock.Real(), slog.New(slog.DiscardHandler))
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- srv.Run(ctx) }()
			tt.close(srv)
			select {
			case err := <-done:
				assert.True(t, errorx.IsReason(err, "LWM2M_SERVE_FAILED"), "%v", err)
			case <-time.After(waitFor):
				t.Fatal("监听关闭后 Run 未退出")
			}
		})
	}
}

func TestConfigDefaults(t *testing.T) {
	c := Config{}.withDefaults()
	assert.Equal(t, DefaultLifetime+c.ExpiryGrace, c.InactivityTimeout, "不活跃超时缺省不小于缺省 lifetime + 宽限期")
	assert.GreaterOrEqual(t, c.InactivityTimeout, DefaultLifetime)
	c = Config{InactivityTimeout: time.Minute}.withDefaults()
	assert.Equal(t, time.Minute, c.InactivityTimeout)
}

func TestServerWarnsLifetimeBeyondInactivity(t *testing.T) {
	var buf syncBuffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	srv, err := Listen(Config{UDPAddr: "127.0.0.1:0", InactivityTimeout: time.Minute}, clock.Real(), logger)
	require.NoError(t, err)
	defer srv.closeListeners()
	tests := []struct {
		name     string
		lifetime time.Duration
		warn     bool
	}{
		{"within", 30 * time.Second, false},
		{"beyond", 120 * time.Second, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf.Reset()
			srv.warnLifetime(Registration{ID: "r", Endpoint: "e", Lifetime: tt.lifetime})
			assert.Equal(t, tt.warn, strings.Contains(buf.String(), "lifetime 超过连接不活跃超时"))
		})
	}
}

// syncBuffer 是并发安全的日志缓冲。
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

// TestServerLifetimeExpiry 用 Fake 时钟验证 lifetime + 宽限期后的过期清理。
func TestServerLifetimeExpiry(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	ts := newTestServer(t, clk, func(c *Config) { c.ExpiryGrace = 5 * time.Second })
	dev := newFakeDevice()
	dev.dialUDP(t, ts.srv.UDPAddr())
	require.Equal(t, codes.Created, dev.register(t, "ep=dev-exp", "lt=30"))

	clk.Advance(35 * time.Second)
	assert.Empty(t, ts.srv.SweepExpired(ctxT(t)), "未超过 lifetime + 宽限期")
	// 每次轮询推进虚拟时间，确保清理协程的 ticker 无论何时创建都会触发。
	require.Eventually(t, func() bool {
		clk.Advance(100 * time.Millisecond)
		return len(ts.ev.of(EventExpired)) == 1
	}, waitFor, tick, "后台清理协程应在 ticker 触发后清理过期注册")
	_, err := ts.srv.Read(ctxT(t), "dev-exp", MustPath(3, 0, 0), FormatText)
	assert.True(t, errorx.IsReason(err, ReasonRegistrationNotFound))
	assert.Equal(t, codes.NotFound, dev.update(t, dev.location, ""))
}

func TestServerDTLSPSK(t *testing.T) {
	ts := newTestServer(t, clock.Real())
	key := []byte("0123456789abcdef")
	require.NoError(t, ts.psk.Add(PSKCredential{Identity: "id-a", Key: key, Endpoint: "dev-a"}))
	require.NoError(t, ts.psk.Add(PSKCredential{Identity: "id-b", Key: key, Endpoint: "dev-b"}))

	dev := newFakeDevice()
	require.NoError(t, dev.dialDTLS(t, ts.srv.DTLSAddr(), "id-a", key))
	require.Equal(t, codes.Created, dev.register(t, "ep=dev-a"))
	reg, ok := ts.srv.Registry().ByEndpoint("dev-a")
	require.True(t, ok)
	assert.True(t, reg.Secure())
	assert.Equal(t, "id-a", reg.PSKIdentity)

	c, err := ts.srv.Read(ctxT(t), "dev-a", MustPath(3, 0, 9), FormatTLV)
	require.NoError(t, err)
	v, _ := c.Value(MustPath(3, 0, 9))
	i, err := v.AsInt()
	require.NoError(t, err)
	assert.Equal(t, int64(80), i)

	// PSK 身份与 endpoint 不匹配：拒绝。
	assert.Equal(t, codes.Forbidden, dev.register(t, "ep=dev-b"))
	require.Len(t, ts.ev.of(EventRejected), 1)

	// 配置了 PSK 的 endpoint 不能走非安全通道注册，也不能用非安全通道更新安全注册。
	plain := newFakeDevice()
	plain.dialUDP(t, ts.srv.UDPAddr())
	assert.Equal(t, codes.Forbidden, plain.register(t, "ep=dev-a"))
	assert.Equal(t, codes.Forbidden, plain.update(t, dev.location, ""))
	assert.Equal(t, codes.Forbidden, plain.deregister(t, dev.location))

	// 未配置 PSK 的 endpoint 走非安全通道正常注册。
	assert.Equal(t, codes.Created, plain.register(t, "ep=dev-plain"))

	// 未知身份（服务端回告警）与错误密钥（服务端静默丢弃 Finished，客户端握手超时）都无法建立连接。
	for name, cred := range map[string]struct {
		identity string
		key      []byte
	}{
		"unknown-identity": {"id-unknown", key},
		"wrong-key":        {"id-a", []byte("fedcba9876543210")},
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, newFakeDevice().dialDTLS(t, ts.srv.DTLSAddr(), cred.identity, cred.key))
		})
	}
	require.Eventually(t, func() bool { return ts.srv.HandshakeFailures() >= 2 }, waitFor, tick)
	_, ok = ts.srv.Registry().ByEndpoint("dev-b")
	assert.False(t, ok)

	assert.Equal(t, codes.Deleted, dev.deregister(t, dev.location))
}

func TestServerDTLSUnreachableAfterClose(t *testing.T) {
	ts := newTestServer(t, clock.Real(), func(c *Config) { c.DTLSConnectionID = true })
	key := []byte("0123456789abcdef")
	require.NoError(t, ts.psk.Add(PSKCredential{Identity: "id-c", Key: key, Endpoint: "dev-c"}))
	dev := newFakeDevice()
	require.NoError(t, dev.dialDTLS(t, ts.srv.DTLSAddr(), "id-c", key))
	require.Equal(t, codes.Created, dev.register(t, "ep=dev-c"))

	obs, err := ts.srv.Observe(ctxT(t), "dev-c", MustPath(3, 0, 13), FormatTLV, func(Notification) {})
	require.NoError(t, err)
	reg, _ := ts.srv.Registry().ByEndpoint("dev-c")
	ts.srv.mu.Lock()
	conn := ts.srv.sessions[reg.ID].conn
	ts.srv.mu.Unlock()
	require.NoError(t, conn.Close())
	require.Eventually(t, func() bool {
		select {
		case <-conn.Done():
			return true
		default:
			return false
		}
	}, waitFor, tick)
	// DTLS 会话只能由客户端重新握手建立，服务端不能按地址重建；已关闭连接上的观察随之结束。
	_, err = ts.srv.Read(ctxT(t), "dev-c", MustPath(3, 0, 0), FormatText)
	assert.True(t, errorx.IsReason(err, ReasonDeviceUnreachable), "%v", err)
	assert.True(t, isClosed(obs.Done()), "DTLS 连接关闭后观察应结束")
}

func TestListenConfigErrors(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
	}{
		{"no-listener", Config{}},
		{"dtls-without-psk", Config{DTLSAddr: "127.0.0.1:0"}},
		{"bad-udp-addr", Config{UDPAddr: "256.0.0.1:0"}},
		{"bad-dtls-addr", Config{DTLSAddr: "256.0.0.1:0", PSK: NewMemoryPSKStore()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Listen(tt.cfg, clock.Real(), slog.New(slog.DiscardHandler))
			require.Error(t, err)
		})
	}
	srv, err := Listen(Config{UDPAddr: "127.0.0.1:0"}, clock.Real(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	assert.Nil(t, srv.DTLSAddr())
	srv.closeListeners()
	srv, err = Listen(Config{DTLSAddr: "127.0.0.1:0", PSK: NewMemoryPSKStore()}, clock.Real(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	assert.Nil(t, srv.UDPAddr())
	srv.closeListeners()
}

func TestCoAPErrorMapping(t *testing.T) {
	tests := map[codes.Code]errorx.Code{
		codes.BadRequest:            errorx.CodeInvalidArgument,
		codes.Unauthorized:          errorx.CodePermissionDenied,
		codes.NotFound:              errorx.CodeNotFound,
		codes.MethodNotAllowed:      errorx.CodeFailedPrecondition,
		codes.NotAcceptable:         errorx.CodeUnimplemented,
		codes.RequestEntityTooLarge: errorx.CodeResourceExhausted,
		codes.InternalServerError:   errorx.CodeInternal,
		codes.ServiceUnavailable:    errorx.CodeUnavailable,
		codes.NotImplemented:        errorx.CodeUnimplemented,
		codes.Conflict:              errorx.CodeUnknown,
	}
	for c, want := range tests {
		err := CoAPError(c)
		assert.Equal(t, want, err.Code(), c.String())
		assert.Equal(t, c.String(), err.Metadata()["coap_code"])
	}
	assert.True(t, errorx.IsCode(transportErr(context.DeadlineExceeded), errorx.CodeDeadlineExceeded))
	assert.True(t, errorx.IsCode(transportErr(context.Canceled), errorx.CodeCanceled))
	assert.True(t, errorx.IsCode(transportErr(io.EOF), errorx.CodeUnavailable))
}
