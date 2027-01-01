package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/chunk"
	"github.com/linxin2429/Starling/protocol/topic"
)

func requestMessage(t *testing.T, class string, kind topic.Kind, edit ...func(*eventv1.DeviceEvent)) *mq.Message {
	t.Helper()
	name := topic.Build(kind, "abc12345", "dev-0001", "")
	info, err := topic.Classify(name)
	require.NoError(t, err)
	r := &eventv1.DeviceRequest{
		Topic: name, Method: info.Method, DeviceMessageId: "1", Params: []byte("{}"),
		WantAck: true, Node: "node1", ConnectionId: "conn1",
	}
	if kind == topic.KindShadowUpdate {
		r.Method = "report"
	}
	mid := idgen.NewString()
	ev := &eventv1.DeviceEvent{
		Mid: mid, TenantId: convTenant.String(), DeviceId: convID.String(), ProductId: convOrg.String(),
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REQUEST, EventTime: timestamppb.New(statusTime),
		ReceiveTime: timestamppb.New(statusTime), Payload: &eventv1.DeviceEvent_Request{Request: r},
	}
	for _, fn := range edit {
		fn(ev)
	}
	subject := mq.EventSubject(mq.Partition(convID, 8), mq.RequestEventType(class), convTenant, convOrg)
	d := delivery(t, subject, mq.CETypeRequestReceived, convTenant, ev)
	d.Header.Set(mq.HeaderSource, mq.SourceOf("processor"))
	d.Header.Set(mq.HeaderID, mid)
	return &d.Message
}

func TestRequestIdentity(t *testing.T) {
	t.Parallel()
	c := &RequestConsumer{Partitions: 8}
	for name, change := range map[string]func(*eventv1.DeviceEvent){
		"tenant":       func(e *eventv1.DeviceEvent) { e.TenantId = idgen.NewString() },
		"product":      func(e *eventv1.DeviceEvent) { e.ProductId = idgen.NewString() },
		"device":       func(e *eventv1.DeviceEvent) { e.DeviceId = "" },
		"gateway":      func(e *eventv1.DeviceEvent) { e.GatewayId = uuid.Nil.String() },
		"mid":          func(e *eventv1.DeviceEvent) { e.Mid = idgen.NewString() },
		"time":         func(e *eventv1.DeviceEvent) { e.ReceiveTime = nil },
		"type":         func(e *eventv1.DeviceEvent) { e.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS },
		"method":       func(e *eventv1.DeviceEvent) { e.GetRequest().Method = "bad" },
		"json":         func(e *eventv1.DeviceEvent) { e.GetRequest().Params = []byte("{") },
		"missing_id":   func(e *eventv1.DeviceEvent) { e.GetRequest().DeviceMessageId = "" },
		"missing_conn": func(e *eventv1.DeviceEvent) { e.GetRequest().ConnectionId = "" },
		"topic":        func(e *eventv1.DeviceEvent) { e.GetRequest().Topic = "foo" },
		"reply":        func(e *eventv1.DeviceEvent) { e.GetRequest().Topic += "_reply" },
		"payload":      func(e *eventv1.DeviceEvent) { e.Payload = nil },
	} {
		t.Run(name, func(t *testing.T) {
			m := requestMessage(t, "config", topic.KindConfigGet, change)
			_, err := c.decode(m)
			require.True(t, mq.IsPermanent(err))
		})
	}
	_, err := c.decode(requestMessage(t, "shadow", topic.KindShadowUpdate, func(e *eventv1.DeviceEvent) { e.Simulated = true }))
	require.ErrorIs(t, err, mq.ErrSkip)
	m := requestMessage(t, "tag", topic.KindDeviceInfoUpdate)
	m.Header.Add(mq.HeaderSource, mq.SourceOf("command"))
	_, err = c.decode(m)
	require.True(t, mq.IsPermanent(err))
}

func TestRequestTypePolicy(t *testing.T) {
	t.Parallel()
	c := &RequestConsumer{Partitions: 8}
	m := requestMessage(t, "config", topic.KindConfigGet)
	m.Header.Set(mq.HeaderType, "iot.device.request.received.v2")
	_, err := c.decode(m)
	require.ErrorIs(t, err, mq.ErrSkip)
	m.Header.Add(mq.HeaderType, mq.CETypeRequestReceived)
	_, err = c.decode(m)
	require.True(t, mq.IsPermanent(err))
	m.Header.Del(mq.HeaderType)
	_, err = c.decode(m)
	require.True(t, mq.IsPermanent(err))
}

func TestRequestRoutes(t *testing.T) {
	t.Parallel()
	c := &RequestConsumer{Partitions: 8}
	for _, tc := range []struct {
		class          string
		kind           topic.Kind
		params         string
		limited, valid bool
	}{
		{"tag", topic.KindDeviceInfoUpdate, "{}", true, true},
		{"tag", topic.KindDeviceInfoDelete, "{}", true, true},
		{"config", topic.KindConfigGet, "{}", false, true},
		{"topo", topic.KindTopoGet, "{}", true, true},
		{"topo", topic.KindTopoAdd, "[]", true, true},
		{"topo", topic.KindTopoDelete, "[]", true, true},
		{"topo", topic.KindSubRegister, "[]", true, true},
		{"file", topic.KindFileUploadRequest, `{"op":"init"}`, true, true},
		{"file", topic.KindFileUploadRequest, `{"op":"complete"}`, false, true},
		{"file", topic.KindFileDownload, `{"fileId":"cfg-1"}`, false, true},
		{"file", topic.KindFileDownload, `{"fileId":"fw-1"}`, false, false},
		{"file", topic.KindCertRenew, "{}", false, false},
		{"shadow", topic.KindFileDownload, "{}", false, false},
	} {
		m := requestMessage(t, tc.class, tc.kind, func(e *eventv1.DeviceEvent) { e.GetRequest().Params = []byte(tc.params) })
		p, err := c.decode(m)
		if !tc.valid {
			require.True(t, mq.IsPermanent(err))
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.limited, p.limited())
	}
}

type requestProbe struct {
	elapsed time.Duration
	replies []string
	codes   []alink.Code
	last    *eventv1.DownlinkMessage
	fault   error
}

func (p *requestProbe) Request(_ string, code alink.Code) { p.codes = append(p.codes, code) }
func (p *requestProbe) Reply(_ context.Context, _, result string, elapsed time.Duration) {
	p.elapsed = elapsed
	p.replies = append(p.replies, result)
}

func (p *requestProbe) send(_ context.Context, _ string, msg *eventv1.DownlinkMessage) error {
	p.last = msg
	return p.fault
}

func TestRequestDurationIncludesSend(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(statusTime.Add(time.Second))
	probe := &requestProbe{}
	c := &RequestConsumer{
		Clock: clk, Partitions: 8, Metrics: probe, IDs: idgen.V7{},
		Send: func(context.Context, string, *eventv1.DownlinkMessage) error {
			clk.Advance(2 * time.Second)
			return nil
		},
	}
	p, err := c.decode(requestMessage(t, "config", topic.KindConfigGet))
	require.NoError(t, err)
	require.NoError(t, c.apply(t.Context(), []*pendingRequest{&p}))
	c.reply(t.Context(), &p)
	require.Equal(t, 3*time.Second, probe.elapsed)
}

func TestRequestDeadlines(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		class   string
		kind    topic.Kind
		ttl     time.Duration
		runLate bool
	}{
		{"topo", topic.KindSubRegister, 30 * time.Second, false},
		{"file", topic.KindFileDownload, 10 * time.Second, false},
		{"config", topic.KindConfigGet, 30 * time.Second, true},
	} {
		t.Run(tc.class, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(statusTime.Add(tc.ttl))
			probe := &requestProbe{}
			c := &RequestConsumer{Partitions: 8, Clock: clk, Metrics: probe, IDs: idgen.V7{}, Send: probe.send}
			p, err := c.decode(requestMessage(t, tc.class, tc.kind))
			require.NoError(t, err)
			run, err := c.admit(ctx, &p, false)
			require.NoError(t, err)
			require.True(t, run)
			require.NoError(t, c.apply(ctx, []*pendingRequest{&p}))
			c.reply(ctx, &p)
			require.Equal(t, []string{"sent"}, probe.replies)
			require.True(t, clk.Now().Add(10*time.Second).Equal(probe.last.ExpireTime.AsTime()))
			if tc.kind == topic.KindFileDownload {
				r, err := chunk.Decode(probe.last.Payload)
				require.NoError(t, err)
				require.Equal(t, alink.CodeUnsupported, r.Code)
			}
			clk.Advance(time.Nanosecond)
			probe.last = nil
			c.reply(ctx, &p)
			require.Nil(t, probe.last)
			require.Equal(t, []string{"sent", "late"}, probe.replies)
			run, err = c.admit(ctx, &p, true)
			require.NoError(t, err)
			require.Equal(t, tc.runLate, run)
			p.Body.WantAck = false
			c.reply(ctx, &p)
			require.Len(t, probe.replies, 2)
		})
	}
}

func TestRequestRedeliveryAndReplyFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clk := clock.NewFake(statusTime)
	probe := &requestProbe{fault: errors.New("publish")}
	c := &RequestConsumer{
		Partitions: 8, Clock: clk, Metrics: probe, IDs: idgen.V7{}, Send: probe.send,
		Limiter: ratelimit.NewLocal(10, ratelimit.WithClock(clk)),
		Limits:  map[string]ratelimit.Limit{"shadow": ratelimit.PerSecond(1)},
	}
	p, err := c.decode(requestMessage(t, "shadow", topic.KindShadowUpdate))
	require.NoError(t, err)
	for _, check := range []struct{ first, allow bool }{{true, true}, {false, true}, {true, false}} {
		run, err := c.admit(ctx, &p, check.first)
		require.NoError(t, err)
		require.Equal(t, check.allow, run)
	}
	c.reply(ctx, &p)
	require.Equal(t, []string{"failed"}, probe.replies)
	require.Equal(t, []alink.Code{alink.CodeTooManyRequests}, probe.codes)
	r, err := alink.ParseReply(probe.last.Payload)
	require.NoError(t, err)
	require.Equal(t, "reply", r.Method)
	require.Equal(t, alink.CodeTooManyRequests, r.Code)
	p.Body.Method = "get"
	require.False(t, p.limited())
	p.Body.Method = "delete"
	clk.Advance(31 * time.Second)
	c.Limiter = nil
	run, err := c.admit(ctx, &p, true)
	require.NoError(t, err)
	require.True(t, run)
}

func TestShadowTenantFailure(t *testing.T) {
	t.Parallel()
	c := &RequestConsumer{Partitions: 8}
	p, err := c.decode(requestMessage(t, "shadow", topic.KindShadowUpdate))
	require.NoError(t, err)
	ps := []pendingRequest{p, p, p, p}
	ps[1].TenantID = idgen.New()
	ps[2].MID = idgen.New()
	fault := errors.New("commit")
	c.Handlers = map[string]RequestHandler{"shadow": func(_ context.Context, reqs []Request) ([]RequestResult, error) {
		if reqs[0].TenantID == ps[1].TenantID {
			require.Len(t, reqs, 1)
			return nil, fault
		}
		require.Len(t, reqs, 2)
		require.Equal(t, ps[0].MID, reqs[0].MID)
		require.Equal(t, ps[2].MID, reqs[1].MID)
		return []RequestResult{{Code: alink.CodeOK}, {Code: alink.CodeInvalidParams}}, nil
	}}
	errs := make([]error, len(ps))
	c.applyShadows(t.Context(), ps, []bool{true, true, true, false}, errs)
	require.Equal(t, []error{nil, fault, nil, nil}, errs)
	require.Equal(t, alink.CodeOK, ps[0].result.Code)
	require.Equal(t, alink.CodeInvalidParams, ps[2].result.Code)

	var perDevice [2][]int
	eachDevice(map[uuid.UUID][]int{idgen.New(): {0, 2}, idgen.New(): {1, 3}}, func(i int) {
		perDevice[i%2] = append(perDevice[i%2], i)
	})
	require.Equal(t, [2][]int{{0, 2}, {1, 3}}, perDevice)
}
