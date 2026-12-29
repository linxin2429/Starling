package subscription

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/httpx"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

type peer struct{ conn *websocket.Conn }

func dial(t *testing.T, addr string, opts *websocket.DialOptions) *peer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(ctx, addr, opts)
	if resp != nil && resp.Body != nil {
		require.NoError(t, resp.Body.Close())
	}
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := conn.CloseNow(); err != nil {
			require.ErrorIs(t, err, net.ErrClosed)
		}
	})
	require.Equal(t, Protocol, conn.Subprotocol())
	conn.SetReadLimit(maxOutput)
	return &peer{conn: conn}
}

func (s *suite) wss(t *testing.T) *peer {
	t.Helper()
	listener := NewListener(s.Service, ":0", nil, nil, slog.New(slog.DiscardHandler))
	e := listener.edge
	srv := httptest.NewTLSServer(httpx.ClientIP(nil)(e))
	t.Cleanup(func() {
		srv.Close()
		require.Eventually(t, func() bool {
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.users == 0 && e.pending == 0
		}, 5*time.Second, time.Millisecond)
	})
	addr := "wss" + strings.TrimPrefix(srv.URL, "https") + "/ws/v1/" + s.name
	return dial(t, addr, &websocket.DialOptions{HTTPClient: srv.Client(), Subprotocols: []string{Protocol}})
}

func (p *peer) send(t *testing.T, frame *v1.ClientFrame) {
	t.Helper()
	wire, err := protojson.Marshal(frame)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, p.conn.Write(ctx, websocket.MessageText, wire))
}

func (p *peer) read(t *testing.T) *v1.ServerFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	kind, wire, err := p.conn.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, websocket.MessageText, kind)
	frame := &v1.ServerFrame{}
	require.NoError(t, protojson.Unmarshal(wire, frame))
	return frame
}

func (p *peer) closed(t *testing.T, want websocket.StatusCode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _, err := p.conn.Read(ctx)
	require.Error(t, err)
	require.Equal(t, want, websocket.CloseStatus(err), err)
}

func open(ticket string) *v1.ClientFrame {
	return &v1.ClientFrame{Operation: &v1.ClientFrame_Open_{Open: &v1.ClientFrame_Open{Ticket: ticket}}}
}

func (p *peer) login(t *testing.T, s *suite) string {
	t.Helper()
	ticket := s.ticket(t)
	p.send(t, open(ticket))
	r := p.read(t)
	require.NotEmpty(t, r.GetReady().GetSessionId())
	require.Equal(t, int64(1), r.GetReady().GetGroupRevision())
	require.Equal(t, int64(1), r.GetReady().GetGeneration())
	require.Equal(t, int32(32), r.GetReady().GetLimits().GetMaxInflight())
	require.Equal(t, s.clk.Now().Add(biz.SessionTTL), r.GetReady().GetExpireTime().AsTime())
	require.Eventually(t, func() bool { return s.clk.Waiters() >= 3 }, 5*time.Second, time.Millisecond)
	return ticket
}

func pullFrame(wait time.Duration) *v1.ClientFrame {
	return &v1.ClientFrame{RequestId: uuid.NewV4().String(), Operation: &v1.ClientFrame_Pull_{
		Pull: &v1.ClientFrame_Pull{MaxMessages: 2, WaitDuration: durationpb.New(wait)},
	}}
}

func (p *peer) request(t *testing.T, frame *v1.ClientFrame) *v1.ServerFrame {
	t.Helper()
	p.send(t, frame)
	r := p.read(t)
	require.Equal(t, frame.GetRequestId(), r.GetRequestId())
	require.Nil(t, r.GetError())
	return r
}

func TestWebSocketOperations(t *testing.T) {
	t.Parallel()
	s := fixture(t, 2)
	p := s.wss(t)
	credential := p.login(t, s)
	replay := s.wss(t)
	replay.send(t, open(credential))
	replay.closed(t, websocket.StatusPolicyViolation)
	batch := p.request(t, pullFrame(0)).GetMessages()
	require.Len(t, batch.GetMessages(), 2)
	first, second := batch.GetMessages()[0], batch.GetMessages()[1]
	result := p.request(t, &v1.ClientFrame{
		RequestId: uuid.NewV4().String(), Operation: &v1.ClientFrame_Extend_{Extend: &v1.ClientFrame_Extend{
			Generation: 1, Receipts: []*v1.SubscriptionExtension{{
				Position: 2, ReceiptToken: second.GetReceiptToken(), Extension: durationpb.New(time.Second),
			}},
		}},
	}).GetResult()
	require.Equal(t, v1.SubscriptionReceiptResult_RESULT_EXTENDED, result.GetResults()[0].GetResult())
	result = p.request(t, &v1.ClientFrame{
		RequestId: uuid.NewV4().String(), Operation: &v1.ClientFrame_Nack_{Nack: &v1.ClientFrame_Nack{
			Generation: 1, Receipts: []*v1.SubscriptionNack{{
				Position: 1, ReceiptToken: first.GetReceiptToken(),
				Reason: v1.SubscriptionNackReason_SUBSCRIPTION_NACK_REASON_TRANSIENT,
			}},
		}},
	}).GetResult()
	require.Equal(t, v1.SubscriptionReceiptResult_RESULT_REQUEUED, result.GetResults()[0].GetResult())
	retried := p.request(t, pullFrame(0)).GetMessages()
	require.Len(t, retried.GetMessages(), 1)
	again := retried.GetMessages()[0]
	require.Equal(t, int32(2), again.GetDeliveryCount())
	require.NotEqual(t, first.GetReceiptToken(), again.GetReceiptToken())
	waiting := pullFrame(20 * time.Second)
	p.send(t, waiting)
	require.Eventually(t, func() bool { return s.clk.Waiters() >= 4 }, 5*time.Second, time.Millisecond)
	duplicate := pullFrame(0)
	p.send(t, duplicate)
	rejected := p.read(t)
	require.Equal(t, duplicate.GetRequestId(), rejected.GetRequestId())
	require.Equal(t, biz.ErrConflict.Reason(), rejected.GetError().GetReason())
	result = p.request(t, &v1.ClientFrame{
		RequestId: uuid.NewV4().String(), Operation: &v1.ClientFrame_Ack_{Ack: &v1.ClientFrame_Ack{
			Generation: 1, Receipts: []*v1.SubscriptionReceipt{
				{Position: 2, ReceiptToken: second.GetReceiptToken()},
				{Position: 1, ReceiptToken: again.GetReceiptToken()},
			},
		}},
	}).GetResult()
	require.Equal(t, int64(2), result.GetCommitted())
	s.clk.Advance(20 * time.Second)
	empty := p.read(t)
	require.Equal(t, waiting.GetRequestId(), empty.GetRequestId())
	require.Empty(t, empty.GetMessages().GetMessages())
	s.db.Denied.Store(true)
	s.clk.Advance(2 * time.Second)
	p.closed(t, websocket.StatusPolicyViolation)
	require.Eventually(t, func() bool { return s.db.Slots.Load() == 0 }, 5*time.Second, time.Millisecond)
}

func TestWebSocketRestrictions(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		body   []byte
		kind   websocket.MessageType
		status websocket.StatusCode
	}{
		"binary":  {[]byte("wrong"), websocket.MessageBinary, websocket.StatusProtocolError},
		"unknown": {[]byte(`{"open":{},"extra":true}`), websocket.MessageText, websocket.StatusProtocolError},
		"large":   {bytes.Repeat([]byte("a"), maxInbound+1), websocket.MessageText, websocket.StatusMessageTooBig},
		"no-open": {[]byte(`{"requestId":"` + uuid.NewV4().String() + `","pull":{}}`), websocket.MessageText, websocket.StatusProtocolError},
		"double":  {[]byte(`{"open":{}}{}`), websocket.MessageText, websocket.StatusProtocolError},
	} {
		t.Run(name, func(t *testing.T) {
			p := fixture(t, 0).wss(t)
			require.NoError(t, p.conn.Write(t.Context(), tc.kind, tc.body))
			p.closed(t, tc.status)
		})
	}
	s := fixture(t, 0)
	p := s.wss(t)
	credential := p.login(t, s)
	p.send(t, open(credential))
	p.closed(t, websocket.StatusProtocolError)
}

func TestWebSocketLifecycle(t *testing.T) {
	t.Parallel()
	s := fixture(t, 0)
	proxies, err := httpx.ParseTrustedProxies([]string{"127.0.0.1/32"})
	require.NoError(t, err)
	listener := NewListener(s.Service, "127.0.0.1:0", proxies, nil, slog.New(slog.DiscardHandler))
	require.NotEmpty(t, listener.Name())
	require.ErrorIs(t, listener.Check(t.Context()), biz.ErrUnavailable)
	var group errgroup.Group
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); require.NoError(t, group.Wait()) })
	group.Go(func() error { return listener.Run(ctx) })
	require.Eventually(t, func() bool { return listener.Check(ctx) == nil }, 5*time.Second, time.Millisecond)
	addr := "ws://" + listener.server.Addr() + "/ws/v1/" + s.name
	for name, tc := range map[string]struct{ suffix, key, value, proto string }{
		"query":     {"?ticket=ignored", "", "", Protocol},
		"origin":    {"", "Origin", "https://example.invalid", Protocol},
		"cookie":    {"", "Cookie", "a=b", Protocol},
		"auth":      {"", "Authorization", "Bearer unknown", Protocol},
		"downgrade": {"", "X-Forwarded-Proto", "http", Protocol},
		"protocol":  {"", "", "", "other"},
		"path":      {"/", "", "", Protocol},
	} {
		t.Run(name, func(t *testing.T) {
			h := http.Header{"X-Forwarded-Proto": {"https"}}
			if tc.key != "" {
				h.Set(tc.key, tc.value)
			}
			_, resp, err := websocket.Dial(ctx, addr+tc.suffix, &websocket.DialOptions{
				HTTPHeader: h, Subprotocols: []string{tc.proto},
			})
			require.Error(t, err)
			require.NotNil(t, resp)
			if resp.Body != nil {
				require.NoError(t, resp.Body.Close())
			}
			require.Equal(t, http.StatusForbidden, resp.StatusCode)
		})
	}
	p := dial(t, addr, &websocket.DialOptions{
		HTTPHeader: http.Header{"X-Forwarded-Proto": {"https"}}, Subprotocols: []string{Protocol},
	})
	p.login(t, s)
	cancel()
	p.closed(t, websocket.StatusGoingAway)
	require.NoError(t, group.Wait())
	require.ErrorIs(t, listener.Check(t.Context()), biz.ErrUnavailable)
	require.Zero(t, s.db.Slots.Load())
}

func TestSocketQueue(t *testing.T) {
	t.Parallel()
	e := &edge{users: maxSessions}
	require.False(t, e.admit())
	s := &socket{edge: e, send: make(chan packet, maxFrames)}
	for range maxFrames {
		require.Zero(t, s.reject(uuid.NewV4().String(), biz.ErrUnknown, false))
	}
	require.Equal(t, websocket.StatusTryAgainLater, s.reject("", biz.ErrConflict, false))
	for range maxFrames {
		packet := <-s.send
		s.release(packet)
		require.Equal(t, make([]byte, len(packet.wire)), packet.wire)
	}
	require.Zero(t, e.pending)
	require.Equal(t, websocket.StatusPolicyViolation, s.reject("", biz.ErrUnavailable, false))
	e.closing = true
	require.Equal(t, websocket.StatusGoingAway, s.reject("", biz.ErrConflict, false))
	e.closing = false
	e.pending = maxTotal
	require.Equal(t, websocket.StatusTryAgainLater, s.reject("", biz.ErrConflict, false))
}

func FuzzDecodeFrame(f *testing.F) {
	f.Add([]byte(`{"open":{"ticket":"` + strings.Repeat("A", 43) + `"}}`))
	f.Add([]byte(`{"requestId":"` + uuid.NewV4().String() + `","pull":{}}`))
	f.Add([]byte(`{"pull":{},"pull":{}}`))
	f.Add([]byte(`{"open":{}}{}`))
	f.Add(bytes.Repeat([]byte("a"), maxInbound+1))
	f.Fuzz(func(t *testing.T, data []byte) {
		frame, status := decodeFrame(data)
		if status == 0 {
			require.NotNil(t, frame.GetOperation())
			require.LessOrEqual(t, len(data), maxInbound)
			return
		}
		require.Nil(t, frame)
	})
}

func TestWebSocketTenantRollback(t *testing.T) {
	t.Parallel()
	s := fixture(t, 2)
	p := s.wss(t)
	p.login(t, s)
	s.db.ExternalOff.Store(true)
	s.clk.Advance(2 * time.Second)
	p.closed(t, websocket.StatusPolicyViolation)
}

func TestWebSocketOpeningTimeout(t *testing.T) {
	t.Parallel()
	s := fixture(t, 0)
	p := s.wss(t)
	require.Eventually(t, func() bool { return s.clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
	s.clk.Advance(3 * time.Second)
	p.closed(t, websocket.StatusPolicyViolation)
	require.Zero(t, s.db.Slots.Load())
}

// 首次会话留有中间空洞。断开连接不能确认在租项，换票后只重领过期且未确认的 41。
func TestWebSocketResumeAfterSparseAcknowledgements(t *testing.T) {
	t.Parallel()
	s := fixture(t, 100)
	receive := func(p *peer, n int32) []*v1.SubscriptionDelivery {
		frame := pullFrame(0)
		frame.GetPull().MaxMessages = n
		b := p.request(t, frame).GetMessages()
		require.Len(t, b.GetMessages(), int(n))
		return b.GetMessages()
	}
	acknowledge := func(p *peer, through int64, messages ...*v1.SubscriptionDelivery) {
		ack := &v1.ClientFrame_Ack{Generation: 1, Receipts: make([]*v1.SubscriptionReceipt, 0, len(messages))}
		for _, item := range messages {
			ack.Receipts = append(ack.Receipts, &v1.SubscriptionReceipt{
				Position: item.GetPosition(), ReceiptToken: item.GetReceiptToken(),
			})
		}
		result := p.request(t, &v1.ClientFrame{
			RequestId: uuid.NewV4().String(), Operation: &v1.ClientFrame_Ack_{Ack: ack},
		}).GetResult()
		require.Equal(t, through, result.GetCommitted())
		require.Len(t, result.GetResults(), len(messages))
		for _, item := range result.GetResults() {
			require.Equal(t, v1.SubscriptionReceiptResult_RESULT_ACKED, item.GetResult())
		}
	}
	first := s.wss(t)
	first.login(t, s)
	acknowledge(first, 32, receive(first, 32)...)
	acknowledge(first, 39, receive(first, 7)...)
	sparse := receive(first, 3)
	acknowledge(first, 40, sparse[2], sparse[0])
	require.NoError(t, first.conn.CloseNow())
	require.Eventually(t, func() bool { return s.db.Slots.Load() == 0 }, 5*time.Second, time.Millisecond)
	s.clk.Advance(30 * time.Second)
	second := s.wss(t)
	second.login(t, s)
	again := receive(second, 1)[0]
	require.Equal(t, int64(41), again.GetPosition())
	require.Equal(t, sparse[1].GetMessageId(), again.GetMessageId())
	require.NotEqual(t, sparse[1].GetReceiptToken(), again.GetReceiptToken())
	acknowledge(second, 42, again)
	acknowledge(second, 74, receive(second, 32)...)
	acknowledge(second, 100, receive(second, 26)...)
}

func TestSocketRejectsStaleBatchBeforeWrite(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := fixture(t, 3)
	issued, err := h.Domain.Issue(ctx, h.db.Command("issue_ticket"), "192.0.2.1")
	require.NoError(t, err)
	k := h.db.Command("open").Key
	k.Tenant = ""
	ss, _, err := h.Domain.Open(ctx, k, "192.0.2.1", issued.Ticket)
	require.NoError(t, err)
	defer h.Domain.Close(ctx, ss)
	batch, p, err := h.Domain.Pull(ctx, ss.Command("pull"), 3, 0, true)
	require.NoError(t, err)
	require.Len(t, batch.Messages, 3)
	require.True(t, h.Domain.CanSend(ctx, p))
	// 帧排队后其他组发现未确认的第二项已经丢失。即使连接和第一项仍有效也不能写出整帧。
	st, err := h.db.Get(ctx, ss.Command("pull").Query)
	require.NoError(t, err)
	require.NoError(t, h.db.Missing(ctx, ss.Ticket.Key, st.Entries[2], biz.GapEvicted))
	_, err = h.Domain.Renew(ctx, ss)
	require.NoError(t, err)
	require.True(t, h.Domain.Writable(p))
	s := socket{edge: &edge{api: h.Service}, auth: ss}
	require.Equal(t, websocket.StatusPolicyViolation, s.write(ctx, packet{pull: true, payload: true, permit: p}))
}

// 停在响应已写出、写循环尚未释放该帧的时刻。客户端此时已读到响应，下一次拉取必须被接受。
func TestSocketAcceptsPullAfterResponse(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := fixture(t, 1)
	issued, err := h.Domain.Issue(ctx, h.db.Command("issue_ticket"), "192.0.2.1")
	require.NoError(t, err)
	k := h.db.Command("open").Key
	k.Tenant = ""
	ss, _, err := h.Domain.Open(ctx, k, "192.0.2.1", issued.Ticket)
	require.NoError(t, err)
	defer h.Domain.Close(ctx, ss)

	accepted, finish := make(chan *websocket.Conn, 1), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{Protocol}})
		if err != nil {
			return
		}
		accepted <- conn
		<-finish
	}))
	defer srv.Close()
	defer close(finish)
	client := dial(t, "ws"+strings.TrimPrefix(srv.URL, "http"), &websocket.DialOptions{Subprotocols: []string{Protocol}})

	s := &socket{
		edge: &edge{api: h.Service}, conn: <-accepted, auth: ss,
		send: make(chan packet, maxFrames), pull: make(chan request, 1),
	}
	first := pullFrame(0)
	require.Zero(t, s.dispatch(ctx, first))
	item := <-s.pull
	require.Zero(t, s.dispatch(ctx, pullFrame(0)))
	require.Contains(t, string((<-s.send).wire), biz.ErrConflict.Reason())

	require.Zero(t, s.offer(&v1.ServerFrame{
		RequestId: item.cmd.RequestID, Response: &v1.ServerFrame_Messages{Messages: &v1.PullSubscriptionMessagesResponse{}},
	}, biz.Permit{}, true))
	require.Zero(t, s.write(ctx, <-s.send))
	require.Equal(t, first.GetRequestId(), client.read(t).GetRequestId())

	next := pullFrame(0)
	require.Zero(t, s.dispatch(ctx, next))
	require.Empty(t, s.send)
	require.Len(t, s.pull, 1)
	require.Equal(t, next.GetRequestId(), (<-s.pull).cmd.RequestID)
}
