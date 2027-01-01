//go:build integration

package data

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/command/internal/biz"
	"github.com/linxin2429/Starling/services/command/internal/testutil"
)

type capture struct {
	mu       sync.Mutex
	messages []*mq.Message
	targets  []string
}

func (p *capture) ForwardCore(_ context.Context, subject string, msg *mq.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, msg)
	p.targets = append(p.targets, subject)
	return nil
}

type setup struct {
	db  *testutil.DB
	r   *Repository
	now time.Time
	pub *capture
}

func TestRepository(t *testing.T) {
	pg, err := pkgtestutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	clk := clock.Real()
	pools := testutil.NewDB(t, pg, clk)
	metrics, err := NewMetrics(prometheus.NewRegistry(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	pub := &capture{}
	w := outbox.NewWriter(outbox.WriterOptions{Service: "command", Clock: clk, IDs: idgen.V7{}})
	events, err := NewEvents(w, pub, 8, clk, idgen.V7{}, metrics)
	require.NoError(t, err)
	repo := NewRepository(Pools{App: pools.App, Platform: pools.Platform, Query: pools.App, StatementTimeout: 5 * time.Second},
		clk, idgen.V7{}, events)
	f := setup{db: pools, r: repo, now: clk.Now().UTC().Truncate(time.Millisecond), pub: pub}
	t.Run("commands", f.commands)
	t.Run("grouping", f.grouping)
	t.Run("groupConflict", f.groupConflict)
	t.Run("replies", f.replies)
	t.Run("scan", f.scan)
	t.Run("awaiting", f.awaiting)
	t.Run("management", f.management)
	t.Run("intents", f.intents)
	t.Run("queue", f.queue)
	t.Run("supersession", f.supersession)
	t.Run("rollback", f.rollback)
	t.Run("isolation", f.isolation)
	t.Run("plans", f.plans)
	t.Run("ruleActions", f.ruleActions)
	t.Run("ruleWriteRecovery", f.ruleWriteRecovery)
	t.Run("ruleReceiver", f.ruleReceiver)
	t.Run("ruleIsolation", f.ruleIsolation)
	t.Run("resendCursor", f.resendCursor)
	t.Run("jobs", func(t *testing.T) { checkJobStorage(t, pg) })
}

func seed(t *testing.T, now time.Time) (context.Context, biz.Command, biz.Request) {
	t.Helper()
	tid, uid := idgen.New(), idgen.NewString()
	p := &principal.Principal{TenantID: tid.String(), ID: uid, Type: principal.TypeUser, DataScope: principal.ScopeAll}
	c := biz.Command{
		Ref:       biz.Ref{TenantID: tid, ID: idgen.NewV7At(now), DeviceID: idgen.New()},
		ProductID: idgen.New(), ProductKey: "p123456789", DeviceName: "dev1", Creator: "user:" + uid,
		Type: biz.Set, Mode: biz.Async, State: biz.Created, Revision: 1, Method: "thing.property.set",
		Topic: "/sys/p123456789/dev1/thing/property/set", QoS: 1, NumericID: 456, PropertyIDs: []string{"light"},
		ParamsJSON: `{"light":true}`, Payload: []byte("test"), CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Hour),
	}
	return principal.WithPrincipal(t.Context(), p), c, biz.Request{Method: "SetDeviceProperties", ID: idgen.New(), Hash: [32]byte{42}}
}

func assertOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("操作失败 %v，原因为 %v", err, errors.Unwrap(err))
	}
}

func (f *setup) commands(t *testing.T) {
	ctx, c, req := seed(t, f.now)
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1, 2}, SpanID: trace.SpanID{3, 4}, TraceFlags: trace.FlagsSampled})
	ctx = trace.ContextWithSpanContext(ctx, sc)
	r := f.r
	assertOK(t, r.Create(ctx, c, req))
	require.ErrorIs(t, r.Create(ctx, c, req), biz.ErrDuplicate)
	got, err := r.Get(ctx, c.Ref)
	assertOK(t, err)
	require.Equal(t, c.PropertyIDs, got.PropertyIDs)
	require.Equal(t, c.Payload, got.Payload)
	require.Equal(t, c.Creator, got.Creator)
	require.NotEmpty(t, got.TraceParent)
	require.Equal(t, parentTrace(ctx), got.TraceParent)
	require.Equal(t, c.Deadline.UnixMilli(), got.Deadline.UnixMilli())
	saved, err := r.Request(ctx, c.TenantID, req)
	assertOK(t, err)
	require.Equal(t, biz.SavedRequest{Resource: c.ID, Hash: req.Hash}, saved)
	other := c.Ref
	other.TenantID = idgen.New()
	_, err = r.Get(ctx, other)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	other = c.Ref
	other.DeviceID = idgen.New()
	_, err = r.Get(ctx, other)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	id, err := r.FindNumeric(ctx, biz.Key{TenantID: c.TenantID, ID: c.DeviceID}, 456, f.now.Add(-time.Hour))
	assertOK(t, err)
	require.Equal(t, c.ID, id)
	var group sync.WaitGroup
	failures := make(chan error, 8)
	for range 8 {
		group.Go(func() {
			_, err := r.Change(ctx, c.Ref, func(m *biz.Change) error {
				m.Answer(biz.Reply{Code: 200, At: f.now, Output: []byte(`{"ok":true}`)}, f.now)
				return nil
			})
			failures <- err
		})
	}
	group.Wait()
	close(failures)
	for err := range failures {
		assertOK(t, err)
	}
	got, err = r.Get(ctx, c.Ref)
	assertOK(t, err)
	require.Equal(t, biz.Succeeded, got.State)
	require.Empty(t, got.Payload)
	require.Equal(t, int64(2), got.Revision)
	require.Len(t, f.pub.messages, 2)
	f.messages(ctx, t, &got)
}

func (f *setup) messages(ctx context.Context, t *testing.T, c *biz.Command) {
	for i, msg := range f.pub.messages {
		event := &eventv1.DeviceEvent{}
		require.NoError(t, proto.Unmarshal(msg.Data, event))
		require.NoError(t, protovalidate.Validate(event))
		require.Equal(t, int64(i+1), event.GetCommand().GetRevision())
		require.Equal(t, c.ID.String(), event.GetCommand().GetCommandMid())
		require.Equal(t, mq.RealtimeSubject(c.TenantID, mq.EventTypeCmd), f.pub.targets[i])
		var payload, headers []byte
		err := f.db.App.Gorm().WithContext(ctx).Raw("SELECT payload,headers FROM mq_outbox WHERE id=?", event.GetMid()).
			Row().Scan(&payload, &headers)
		require.NoError(t, err)
		require.Equal(t, msg.Data, payload)
		require.Equal(t, c.TraceParent, msg.Header.Get(mq.HeaderTraceparent))
		data, err := json.Marshal(msg.Header)
		require.NoError(t, err)
		require.JSONEq(t, string(headers), string(data))
	}
}
