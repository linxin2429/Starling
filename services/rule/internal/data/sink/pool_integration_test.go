//go:build integration

package sink

import (
	"context"
	"crypto/sha256"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wire "github.com/linxin2429/Starling/services/rule/internal/sinkwire"
)

type authorityClient struct {
	v1.InternalServiceClient
	store *Store
}

func (a authorityClient) AuthorizeSinkAttempt(ctx context.Context, r *v1.AuthorizeSinkAttemptRequest,
	_ ...grpc.CallOption,
) (*v1.AuthorizeSinkAttemptResponse, error) {
	work := r.GetDeliveryId()
	probe := r.GetTestId() != ""
	if probe {
		work = r.GetTestId()
	}
	subject := &principal.Principal{ID: owner(r.GetGroup()), Type: principal.TypeService}
	m, err := a.store.Issue(principal.WithPrincipal(ctx, subject), biz.Ticket{
		Tenant: r.GetTenantId(), Group: r.GetGroup(), WorkID: work, Probe: probe, RequestID: r.GetRequestId(),
		AttemptID: r.GetAttemptId(), Generation: r.GetLeaseGeneration(),
	})
	if err != nil {
		return nil, err
	}
	defer m.Clear()
	return wire.Response(m), nil
}

type controlledReceiver struct{ count atomic.Int32 }

func (a *controlledReceiver) Do(ctx context.Context, m *biz.Material, start func(context.Context) error) biz.Outcome {
	if len(m.Payload) == 0 || start(ctx) != nil {
		return biz.Result(biz.Rejected, "REJECTED", nil)
	}
	a.count.Add(1)
	return biz.Result(biz.Confirmed, "OK", m.Payload)
}

type gauges struct {
	updates atomic.Int64
}

func (g *gauges) SinkOldest(string, time.Duration)   { g.updates.Add(1) }
func (g *gauges) SinkBudget(string, string, float64) { g.updates.Add(1) }
func (g *gauges) SinkCircuits(string, int)           { g.updates.Add(1) }

func (f *fixture) bus(t *testing.T) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Name, cfg.Servers = "rule", []string{mqtest.StartNATS(t)}
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(t.Context()))) })
	ctx := t.Context()
	queue := mq.SinkStream("north", []uuid.UUID{uuid.MustParse(f.actor.Tenant)}, 2048, mq.StreamOptions{MaxBytes: 256 << 20})
	require.Error(t, f.BindStreams(ctx, conn))
	require.NoError(t, mq.EnsureStreams(ctx, conn.JetStream(), queue))
	require.NoError(t, f.BindStreams(ctx, conn))
	require.Positive(t, f.Registry[f.actor.Tenant].StreamCreatedNS)
	require.NoError(t, f.worker.Verify(ctx, conn, "north"))
	require.ErrorIs(t, f.worker.Verify(ctx, conn, "south"), biz.ErrDenied)
	require.ErrorIs(t, f.worker.Verify(ctx, conn, "app"), biz.ErrDenied)
	require.ErrorIs(t, f.foreign.Verify(ctx, conn, "north"), biz.ErrDenied)
	return conn
}

func (f *fixture) pipeline(t *testing.T) {
	t.Helper()
	conn := f.bus(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	f.Publisher = mq.NewPublisher(conn, mq.PublisherOptions{Service: "rule"})
	signals := new(gauges)
	writer := NewPublisherPool(f.Store, nil, signals)
	tenants := []string{f.actor.Tenant}
	require.False(t, writer.recovered(ctx, tenants))
	require.NoError(t, f.Backpressure(ctx, tenants[0], true))
	require.True(t, writer.recovered(ctx, tenants))
	route := f.Registry[tenants[0]]
	route.StreamCreatedNS++
	f.Registry[tenants[0]] = route
	require.False(t, writer.recovered(ctx, tenants))
	route.StreamCreatedNS--
	f.Registry[tenants[0]] = route
	writer.pressure(ctx, tenants, false)
	a := f.freeze(t)
	require.NoError(t, f.Backpressure(ctx, tenants[0], true))
	require.False(t, writer.recovered(ctx, tenants))
	require.Equal(t, "rule-sink-publisher", writer.Name())
	require.ErrorIs(t, writer.Check(ctx), biz.ErrUnavailable)
	var group errgroup.Group
	defer func() { cancel(); require.NoError(t, group.Wait()) }()
	group.Go(func() error { return writer.Run(ctx) })
	stream, err := conn.JetStream().Stream(ctx, "SINK_north")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := stream.Info(ctx)
		return err == nil && info.State.Msgs == 1 && signals.updates.Load() >= 12
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, writer.Check(ctx))
	first, err := stream.GetMsg(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, a.ActionID, first.Header.Get(mq.HeaderID))
	p := biz.Pointer{
		Tenant: a.TenantID, Group: "north", Action: a.ActionID, Target: a.DestinationID, Dispatch: a.DispatchID,
		Route: 1, Revision: a.TargetRevision, Sequence: 1, Digest: sha256.Sum256(first.Data),
	}
	require.NoError(t, f.worker.Accept(ctx, p))
	require.Eventually(t, func() bool {
		r, err := f.Result(ctx, a.TenantID, a.ActionID)
		return err == nil && r.Status == wf.Accepted
	}, 5*time.Second, 10*time.Millisecond)
	f.result(t, a, wf.Accepted)
	adapter := new(controlledReceiver)
	worker := &biz.Worker{
		Store: &f.worker, Permits: Client{Rule: authorityClient{store: f.Store}}, Adapter: adapter,
		Registry: f.Registry, Clock: f.clk, External: f.External,
	}
	ready := make(chan struct{})
	reader := NewDeliveryPool(worker, nil, ready)
	require.Equal(t, "rule-sink-worker", reader.Name())
	group.Go(func() error { return reader.Run(ctx) })
	require.ErrorIs(t, reader.Check(ctx), biz.ErrUnavailable)
	require.Zero(t, adapter.count.Load())
	close(ready)
	require.Eventually(t, func() bool {
		r, err := f.Result(ctx, a.TenantID, a.ActionID)
		return err == nil && r.Status == wf.Succeeded
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, reader.Check(ctx))
	f.result(t, a, wf.Succeeded)
	require.Equal(t, int32(1), adapter.count.Load())
	cancel()
	require.NoError(t, group.Wait())
	require.ErrorIs(t, reader.Check(ctx), biz.ErrUnavailable)
	require.ErrorIs(t, writer.Check(ctx), biz.ErrUnavailable)
}
