package service_test

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protojson"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/push/conf"
	"github.com/linxin2429/Starling/services/push/internal/biz"
	"github.com/linxin2429/Starling/services/push/internal/data"
	"github.com/linxin2429/Starling/services/push/internal/service"
)

const (
	authFrame  = `{"id":"auth","authenticate":{"accessToken":"ok"}}`
	taskFrame  = `{"id":"task","subscribe":{"subscriptionId":"one","types":["UPDATE_TYPE_TASK"]}}`
	streamBody = `{"subscriptions":[{"subscriptionId":"one","types":["UPDATE_TYPE_TASK"]}]}`
	testDevice = "devices/0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
)

type server struct {
	ts           *httptest.Server
	hub          *biz.Hub
	clock        clock.Clock
	id           biz.Identity
	reg          *prometheus.Registry
	subscribeErr error
	resolveGate  chan struct{}
	requestDone  func()
	mu           sync.Mutex
	send         func(*biz.Update)
}

func (s *server) Verify(_ context.Context, token string) (biz.Identity, error) {
	switch token {
	case "ok":
		return s.id, nil
	case "delayed":
		if f, ok := s.clock.(*clock.Fake); ok {
			f.Advance(4 * time.Second)
		}
		return s.id, nil
	case "short":
		id := s.id
		id.Expire = s.clock.Now().Add(150 * time.Millisecond)
		return id, nil
	case "expired":
		return biz.Identity{}, biz.ErrExpired
	default:
		return biz.Identity{}, biz.ErrTokenInvalid
	}
}

func (s *server) Allowed(context.Context, *principal.Principal, []string) (map[string]bool, error) {
	return map[string]bool{"data:property:read": true, "device:deviceImportTask:read": true}, nil
}

func (s *server) CurrentVersion(context.Context, uuid.UUID, []string) (int64, bool, error) {
	return 1, true, nil
}

func (s *server) Visible(ctx context.Context, _ uuid.UUID, _ biz.ScopeSnapshot, ids []uuid.UUID) ([]uuid.UUID, error) {
	if s.resolveGate != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.resolveGate:
		}
	}
	return ids[:1], nil
}

func (s *server) Subscribe(_ context.Context, _ uuid.UUID, handle func(*biz.Update)) (biz.TenantStream, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.send = handle
	return s, s.subscribeErr
}

func (s *server) Dropped() (uint64, error) { return 0, nil }

func (s *server) Close() error { return nil }

func newServer(t *testing.T, options ...func(*server, *conf.Config)) *server {
	t.Helper()
	c := conf.DefaultConfig()
	c.Session.DrainWindow = 0
	id := biz.Identity{UserID: uuid.UUID(idgen.New()), TenantID: uuid.UUID(idgen.New()), ClientID: uuid.UUID(idgen.New()), UserVersion: 1}
	id.Principal = &principal.Principal{
		Type: principal.TypeUser, ID: id.UserID.String(), TenantID: id.TenantID.String(),
		Roles: []string{"admin"}, DataScope: principal.ScopeAll, PermVersion: 1,
	}
	s := &server{clock: clock.Real(), id: id, reg: prometheus.NewRegistry()}
	for _, fn := range options {
		fn(s, &c)
	}
	s.id.Issued = s.clock.Now()
	s.id.Expire = s.clock.Now().Add(time.Hour)
	m, err := data.NewMetrics(s.reg, c.Limits.Capacity)
	require.NoError(t, err)
	log := slog.New(slog.DiscardHandler)
	tr := noop.NewTracerProvider().Tracer("push")
	s.hub = biz.NewHub(biz.Options{
		Capacity: c.Limits.Capacity, Session: c.Session, Queue: c.Queue, Visibility: c.Visibility,
		Realtime: c.Realtime, Revocation: c.Revocation, NoticesPerSecond: c.Notice.PerSecond,
	}, biz.Dependencies{
		Clock: s.clock, IDs: idgen.V7{}, Tokens: s, Permissions: s, Devices: s, Realtime: s, Metrics: m, Logger: log, Access: log, Tracer: tr,
	})
	e := service.Edge{
		Hub: s.hub, Limits: c.Limits, Origins: []string{"https://allowed.example"}, Clock: s.clock,
		Handshakes: ratelimit.NewLocal(10, ratelimit.WithClock(s.clock)), Metrics: m, Errors: service.ErrorWriter(), Logger: log, Tracer: tr,
	}
	ctx, cancel := context.WithCancel(t.Context())
	var group errgroup.Group
	group.Go(func() error { return s.hub.Run(ctx) })
	<-s.hub.Started()
	mw, err := httpx.Metrics(s.reg, "realtime")
	require.NoError(t, err)
	handler := httpx.Chain(e.Handler(), httpx.RequestID(), mw, httpx.AccessLog(log, slog.LevelInfo),
		httpx.Recover(log, e.Errors), httpx.SecurityHeaders(), httpx.ClientIP(nil))
	if s.requestDone != nil {
		inner := handler
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			inner.ServeHTTP(w, r)
			s.requestDone()
		})
	}
	s.ts = httptest.NewServer(handler)
	t.Cleanup(func() { cancel(); s.ts.Close(); require.NoError(t, group.Wait()) })
	return s
}

func (s *server) dial(t *testing.T) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, s.ts.URL+service.WebSocketPath, &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": {"https://allowed.example"}, "Accept-Language": {"en"}},
	})
	if resp != nil && resp.Body != nil {
		require.NoError(t, resp.Body.Close())
	}
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := c.CloseNow(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("WebSocket 关闭失败: %v", err)
		}
	})
	return c
}

func write(t *testing.T, c *websocket.Conn, raw string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	require.NoError(t, c.Write(ctx, websocket.MessageText, []byte(raw)))
}

func read(t *testing.T, c *websocket.Conn) *pushv1.ServerFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	kind, raw, err := c.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, websocket.MessageText, kind)
	frame := &pushv1.ServerFrame{}
	require.NoError(t, protojson.Unmarshal(raw, frame))
	return frame
}

// readReply 跳过心跳。连接空闲即发送心跳，认证完成前也可能先收到。
func readReply(t *testing.T, c *websocket.Conn) *pushv1.ServerFrame {
	t.Helper()
	for {
		if frame := read(t, c); frame.GetHeartbeat() == nil {
			return frame
		}
	}
}

func readClose(t *testing.T, c *websocket.Conn, code int, reason string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	_, _, err := c.Read(ctx)
	closed, ok := errors.AsType[websocket.CloseError](err)
	require.True(t, ok, "非标准关闭: %v", err)
	require.Equal(t, code, int(closed.Code))
	require.Equal(t, reason, closed.Reason)
}

func (s *server) counter(t *testing.T, name string, want map[string]string) float64 {
	t.Helper()
	groups, err := s.reg.Gather()
	require.NoError(t, err)
	for _, g := range groups {
		if g.GetName() != name {
			continue
		}
		for _, point := range g.GetMetric() {
			labels := map[string]string{}
			for _, p := range point.GetLabel() {
				labels[p.GetName()] = p.GetValue()
			}
			ok := true
			for k, v := range want {
				ok = ok && labels[k] == v
			}
			if ok {
				return point.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestWebSocketAndRevocation(t *testing.T) {
	done := make(chan struct{})
	s := newServer(t, func(s *server, _ *conf.Config) {
		s.clock = clock.NewFake(time.Unix(1800000000, 0))
		s.requestDone = sync.OnceFunc(func() { close(done) })
	})
	c := s.dial(t)
	write(t, c, strings.Replace(authFrame, `"ok"`, `"delayed"`, 1))
	require.Equal(t, pushv1.SessionStatus_STATE_ACTIVE, read(t, c).GetSession().GetState())
	write(t, c, `{"id":"one","subscribe":{"subscriptionId":"s","types":["UPDATE_TYPE_STATUS","UPDATE_TYPE_EXTRA","UPDATE_TYPE_PROPERTY"],"devices":["`+testDevice+`","devices/00000000-0000-7000-8000-000000000001"]}}`)
	sub := read(t, c).GetSubscription()
	require.Equal(t, []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PROPERTY}, sub.GetActiveTypes())
	require.Equal(t, []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_STATUS}, sub.GetDeniedTypes())
	require.Len(t, sub.GetUnavailableDevices(), 1)
	write(t, c, strings.Replace(taskFrame, "UPDATE_TYPE_TASK", "UPDATE_TYPE_EXTRA", 1))
	require.Equal(t, errorx.ReasonInvalidArgument, read(t, c).GetError().GetReason())
	write(t, c, `{"id":"two","unsubscribe":{"subscriptionId":"s"}}`)
	require.Empty(t, read(t, c).GetSubscription().GetActiveTypes())
	s.hub.SessionsRevoked(s.id.TenantID, s.id.UserID, []uuid.UUID{s.id.ClientID})
	v := read(t, c).GetError()
	require.True(t, v.GetClosing())
	require.Equal(t, "SESSION_REVOKED", v.GetReason())
	require.NotEmpty(t, v.GetConnectionId())
	require.Contains(t, v.GetMessage(), "revoked")
	readClose(t, c, 4401, "SESSION_REVOKED")
	// WebSocket 读写已移交给集线器，关闭帧可能先于 HTTP 中间件记录指标。
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		t.Fatal("HTTP 升级请求未结束")
	}
	require.Equal(t, 1.0, s.counter(t, "iot_push_handshakes_total", map[string]string{"transport": "websocket", "result": "ok"}))
	require.Equal(t, 1.0, s.counter(t, "iot_http_requests_total", map[string]string{"server": "realtime", "route": service.WebSocketPath, "code": "101"}))
}

func TestWSProtocolFailures(t *testing.T) {
	s := newServer(t)
	for _, tc := range []struct {
		name, raw string
		kind      websocket.MessageType
		code      int
		reason    string
	}{
		{"认证前订阅", taskFrame, websocket.MessageText, 4401, errorx.ReasonUnauthenticated},
		{"无效令牌", strings.Replace(authFrame, `"ok"`, `"bad"`, 1), websocket.MessageText, 4401, "TOKEN_INVALID"},
		{"二进制", authFrame, websocket.MessageBinary, 1003, errorx.ReasonInvalidArgument},
		{"非法JSON", "{", websocket.MessageText, 1007, errorx.ReasonInvalidArgument},
		{"非法UTF8", "\xff", websocket.MessageText, 1007, errorx.ReasonInvalidArgument},
		{"超长", strings.Repeat("x", 65537), websocket.MessageText, 1009, errorx.ReasonInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := s.dial(t)
			require.NoError(t, c.Write(t.Context(), tc.kind, []byte(tc.raw)))
			v := read(t, c).GetError()
			require.True(t, v.GetClosing())
			require.Equal(t, tc.reason, v.GetReason())
			readClose(t, c, tc.code, tc.reason)
		})
	}
}

func TestWSUnavailableTwice(t *testing.T) {
	s := newServer(t, func(s *server, _ *conf.Config) { s.subscribeErr = biz.ErrUnavailable })
	c := s.dial(t)
	for _, closing := range []bool{false, true} {
		write(t, c, authFrame)
		v := read(t, c).GetError()
		require.Equal(t, errorx.ReasonUnavailable, v.GetReason())
		require.Equal(t, closing, v.GetClosing())
	}
	readClose(t, c, 1011, errorx.ReasonUnavailable)
	require.Eventually(t, func() bool {
		return s.counter(t, "iot_push_handshakes_total", map[string]string{"transport": "websocket", "result": "unavailable"}) == 1
	}, 3*time.Second, 10*time.Millisecond)
}

func TestWSExpiredWaitBudgetAndHeartbeat(t *testing.T) {
	s := newServer(t, func(_ *server, c *conf.Config) {
		c.Session.AuthenticateTimeout = 500 * time.Millisecond
		c.Session.WSHeartbeat = 100 * time.Millisecond
	})
	c := s.dial(t)
	write(t, c, authFrame)
	require.NotNil(t, readReply(t, c).GetSession())
	require.NotNil(t, read(t, c).GetHeartbeat())
	d := s.dial(t)
	for range 2 {
		write(t, d, strings.Replace(authFrame, `"ok"`, `"expired"`, 1))
		require.Equal(t, "TOKEN_EXPIRED", readReply(t, d).GetError().GetReason())
	}
	require.Equal(t, errorx.ReasonUnauthenticated, readReply(t, d).GetError().GetReason())
	readClose(t, d, 4401, errorx.ReasonUnauthenticated)
}

func TestWSResolverNeverBlocksOtherRequests(t *testing.T) {
	s := newServer(t, func(s *server, _ *conf.Config) { s.resolveGate = make(chan struct{}) })
	c := s.dial(t)
	write(t, c, authFrame)
	require.NotNil(t, read(t, c).GetSession())
	write(t, c, `{"id":"pending","subscribe":{"subscriptionId":"slow","types":["UPDATE_TYPE_PROPERTY"],"devices":["`+testDevice+`"]}}`)
	write(t, c, taskFrame)
	require.Equal(t, "task", read(t, c).GetClientFrameId())
	write(t, c, `{"id":"cancel","unsubscribe":{"subscriptionId":"slow"}}`)
	require.Equal(t, errorx.ReasonConflict, read(t, c).GetError().GetReason())
	require.Equal(t, "cancel", read(t, c).GetClientFrameId())
	close(s.resolveGate)
}

func (s *server) http(t *testing.T, method, path, body string, headers map[string]string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, method, s.ts.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := s.ts.Client().Do(req)
	require.NoError(t, err)
	return resp
}

func TestHTTPFailures(t *testing.T) {
	s := newServer(t)
	for _, tc := range []struct {
		method, path, body string
		headers            map[string]string
		code               int
		reason             string
	}{
		{"GET", service.WebSocketPath, "", nil, 400, errorx.ReasonInvalidArgument},
		{"POST", service.WebSocketPath, "", nil, 405, errorx.ReasonMethodNotAllowed},
		{"GET", "/api/v1/realtime/missing", "", nil, 404, errorx.ReasonRouteNotFound},
		{"GET", service.WebSocketPath, "", map[string]string{"Origin": "https://denied.example"}, 403, errorx.ReasonPermissionDenied},
		{"POST", service.SSEPath, streamBody, map[string]string{"X-Tenant-Id": ""}, 403, errorx.ReasonTenantMismatch},
		{"POST", service.SSEPath, streamBody, nil, 401, errorx.ReasonUnauthenticated},
		{"POST", service.SSEPath, "{}", nil, 400, errorx.ReasonInvalidArgument},
		{"POST", service.SSEPath, strings.Repeat("x", 65537), nil, 413, errorx.ReasonRequestBodyTooLarge},
		{"POST", service.SSEPath, streamBody, map[string]string{"Authorization": "Bearer expired"}, 401, "TOKEN_EXPIRED"},
		{"POST", service.SSEPath, streamBody, map[string]string{"Authorization": "Bearer bad"}, 401, "TOKEN_INVALID"},
	} {
		resp := s.http(t, tc.method, tc.path, tc.body, tc.headers)
		require.Equal(t, tc.code, resp.StatusCode, tc.reason)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		var problem httpx.ErrorBody
		require.NoError(t, json.Unmarshal(body, &problem))
		require.Equal(t, tc.reason, problem.Reason)
		require.NotEmpty(t, problem.RequestID)
	}
}

func TestSSEFormattingAndExpiry(t *testing.T) {
	s := newServer(t, func(_ *server, c *conf.Config) { c.Session.SSEHeartbeat = 25 * time.Millisecond })
	resp := s.http(t, "POST", service.SSEPath, streamBody, map[string]string{
		"Authorization": "Bearer short", "Origin": s.ts.URL,
	})
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, "no", resp.Header.Get("X-Accel-Buffering"))
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	text := string(body)
	require.Contains(t, text, "event: session\ndata: {")
	require.Contains(t, text, "event: subscription\ndata: {")
	require.Contains(t, text, ": heartbeat\n\n")
	require.Contains(t, text, "TOKEN_EXPIRED")
	require.NotContains(t, text, "id: ")
}

func TestSSEUserVersionRaised(t *testing.T) {
	s := newServer(t)
	resp := s.http(t, "POST", service.SSEPath, streamBody, map[string]string{"Authorization": "Bearer ok"})
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	r := bufio.NewReader(resp.Body)
	line, err := r.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "event: session\n", line)
	s.hub.UserVersionRaised(s.id.TenantID, s.id.UserID, 2)
	body, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Contains(t, string(body), "TOKEN_REFRESH_REQUIRED")
}

// WS 写出阻塞时，读协程也可能因为底层连接关闭而退出。关闭指标应始终保留最先发生的写超时。
func TestWSStoppedReader(t *testing.T) {
	s := newServer(t, func(_ *server, c *conf.Config) {
		c.Session.WriteTimeout = 150 * time.Millisecond
		c.Queue.Frames = 1
	})
	c := s.dial(t)
	write(t, c, authFrame)
	require.NotNil(t, read(t, c).GetSession())
	write(t, c, taskFrame)
	require.NotNil(t, read(t, c).GetSubscription())
	s.mu.Lock()
	send := s.send
	s.mu.Unlock()
	payload := []byte(`{"task":{"task":"` + strings.Repeat("d", 8<<20) + `"}}`)
	for range 5 {
		send(&biz.Update{
			Kind: biz.Task, TaskKind: biz.Import, Received: s.clock.Now(),
			Encode: func() (biz.Frame, error) { return biz.Frame{Event: "task", Data: payload}, nil },
		})
	}
	require.Eventually(t, func() bool {
		return s.counter(t, "iot_push_closes_total", map[string]string{"reason": "slow_consumer"}) > 0
	}, 3*time.Second, 20*time.Millisecond)
	require.Positive(t, s.counter(t, "iot_push_dropped_total", map[string]string{"reason": "queue_overflow"}))
	require.Zero(t, s.counter(t, "iot_push_closes_total", map[string]string{"reason": "heartbeat"}))
}

func TestWSOverflowAndRecovery(t *testing.T) {
	s := newServer(t, func(_ *server, c *conf.Config) { c.Queue.Frames = 1 })
	c := s.dial(t)
	c.SetReadLimit(2 << 20)
	write(t, c, authFrame)
	require.NotNil(t, read(t, c).GetSession())
	write(t, c, taskFrame)
	require.NotNil(t, read(t, c).GetSubscription())
	s.mu.Lock()
	send := s.send
	s.mu.Unlock()
	payload := []byte(`{"task":{"task":"` + strings.Repeat("d", 1<<20) + `"}}`)
	for range 16 {
		send(&biz.Update{
			Kind: biz.Task, TaskKind: biz.Import, Received: s.clock.Now(),
			Encode: func() (biz.Frame, error) { return biz.Frame{Event: "task", Data: payload}, nil },
		})
	}
	for {
		frame := read(t, c)
		if loss := frame.GetDataLoss(); loss != nil {
			require.Equal(t, pushv1.DataLoss_CAUSE_QUEUE_OVERFLOW, loss.GetCause())
			require.Equal(t, []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_TASK}, loss.GetTypes())
			break
		}
		require.NotNil(t, frame.GetTask())
	}
	write(t, c, `{"id":"end","unsubscribe":{"subscriptionId":"one"}}`)
	// 已进入 TCP 发送缓冲区的推送和后续溢出提示可能先于取消应答到达。
	for {
		f := read(t, c)
		require.Nil(t, f.GetError())
		if f.GetClientFrameId() == "end" {
			require.Empty(t, f.GetSubscription().GetActiveTypes())
			break
		}
	}
}
