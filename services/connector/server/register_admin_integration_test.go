//go:build integration

package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

const (
	managementPK = "product0001"
	managementDN = "sensor0001"
)

type adminBackend struct {
	devicev1.InternalServiceClient
	productclient.Resolver
	current  session.Session
	hidden   atomic.Bool
	calls    atomic.Int64
	started  chan biz.Control
	outcomes chan biz.Outcome
}

func (b *adminBackend) ResolveDeviceTargets(_ context.Context, r *devicev1.ResolveDeviceTargetsRequest,
	_ ...grpc.CallOption,
) (*devicev1.ResolveDeviceTargetsResponse, error) {
	if b.hidden.Load() || r.GetTenantId() != b.current.TenantID.String() {
		return &devicev1.ResolveDeviceTargetsResponse{ExcludedCount: 1}, nil
	}
	return &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{{
		DeviceId: r.GetDeviceIds().GetDeviceIds()[0], ProductId: b.current.ProductID.String(), DeviceName: managementDN,
	}}}, nil
}

func (b *adminBackend) ResolveProductConfig(context.Context, productclient.Key) (*productv1.ProductConfig, error) {
	return &productv1.ProductConfig{
		TenantId: b.current.TenantID.String(), ProductId: b.current.ProductID.String(),
		ProductKey: managementPK, Revision: 1,
	}, nil
}

func (b *adminBackend) Send(ctx context.Context, node string, control biz.Control) biz.Outcome {
	b.calls.Add(1)
	if node != b.current.Node {
		return biz.Rejected
	}
	b.started <- control
	select {
	case result := <-b.outcomes:
		return result
	case <-ctx.Done():
		return biz.Timeout
	}
}

type adminStack struct {
	adminEnvironment
	backend *adminBackend
	kv      *cache.Client
	mq      *mq.Conn
	metrics *prometheus.Registry
	caller  *principal.Principal
	name    string
}

func newAdminStack(t *testing.T) adminStack {
	t.Helper()
	ctx := t.Context()
	v, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, v.Terminate()) })
	cfg := cache.DefaultConfig("connector")
	cfg.Addrs = []string{v.Addr}
	cfg.Password = v.Password
	cfg.MaxRetries = -1
	cfg.ReadTimeout, cfg.WriteTimeout = 250*time.Millisecond, 250*time.Millisecond
	kv, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, kv.Close()) })
	natsCfg := mq.DefaultConfig()
	natsCfg.Servers = []string{mqtest.StartNATS(t)}
	metrics := prometheus.NewRegistry()
	conn, err := mq.Connect(ctx, natsCfg, mq.WithRegisterer(metrics))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	b := &adminBackend{current: session.Session{
		TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New(), Node: "node-1", Revision: 8,
		Epoch: 7, ConnectionID: managementPK + "." + managementDN + "#7",
		MQTTVersion: "5", ConnectTime: time.UnixMilli(12345678).UTC(),
	}, started: make(chan biz.Control, 16), outcomes: make(chan biz.Outcome, 16)}
	opts := productclient.DefaultOptions()
	opts.MaxEntries, opts.MaxNegativeEntries, opts.MaxThingModels = 10, 10, 10
	products, err := productclient.NewCache(b, opts)
	require.NoError(t, err)
	e := startAdmin(t, adminDeps{
		device: b, products: products, cache: kv, publisher: mq.NewPublisher(conn, mq.PublisherOptions{Service: "connector"}),
		control: b,
	})
	caller := &principal.Principal{
		Type: principal.TypeUser, ID: idgen.New().String(), TenantID: b.current.TenantID.String(),
		Roles: []string{"tenant_admin"}, DataScope: principal.ScopeAll, SessionID: idgen.New().String(),
	}
	return adminStack{
		adminEnvironment: e, backend: b, kv: kv, mq: conn, caller: caller, metrics: metrics,
		name: "deviceSessions/" + b.current.DeviceID.String(),
	}
}

func TestAdminDisconnectAudit(t *testing.T) {
	e := newAdminStack(t)
	ctx := e.principalContext(t, e.caller)
	b := e.backend
	read := &connectorv1.GetDeviceSessionRequest{Name: e.name}
	req := &connectorv1.DisconnectDeviceSessionRequest{Name: e.name, RequestId: uuid.NewString()}
	_, err := e.client.DisconnectDeviceSession(ctx, req)
	require.ErrorIs(t, err, admin.ErrDeviceSessionNotFound)
	require.NoError(t, e.kv.HSet(ctx, session.Key(managementPK, managementDN), session.Encode(b.current)).Err())
	got, err := e.client.GetDeviceSession(ctx, read)
	require.NoError(t, err)
	assert.Equal(t, b.current.Epoch, got.GetEpoch())
	_, err = e.client.DisconnectDeviceSession(ctx, req)
	require.ErrorIs(t, err, admin.ErrDeviceSessionNotFound, "重放首次离线结果")
	req.RequestId = uuid.NewString()
	_, err = e.client.DisconnectDeviceSession(ctx, req)
	require.ErrorIs(t, err, admin.ErrUnavailable, "失去租约不执行")
	require.NoError(t, e.kv.Set(ctx, "iot:node:"+b.current.Node, "alive:123", time.Minute).Err())
	_, err = e.client.DisconnectDeviceSession(ctx, req)
	require.ErrorIs(t, err, admin.ErrUnavailable, "AUDIT 流不存在时不执行")
	assert.Zero(t, b.calls.Load())
	require.NoError(t, mq.EnsureStreams(ctx, e.mq.JetStream(), mq.AuditStream(mq.StreamOptions{})))
	stream, err := e.mq.JetStream().Stream(ctx, mq.StreamAudit)
	require.NoError(t, err)

	gatewayID := idgen.New().String()
	e.cancelAndRetry(metadata.AppendToOutgoingContext(ctx, grpcx.HeaderRequestID, gatewayID), t, req)
	e.assertAudit(t, stream, 1, gatewayID, "")
	assert.Equal(t, int64(1), b.calls.Load())

	// 重放也须重新授权，不得借用旧的请求 ID 读取越权的设备信息。
	b.hidden.Store(true)
	_, err = e.client.DisconnectDeviceSession(ctx, req)
	require.ErrorIs(t, err, admin.ErrDeviceSessionNotFound)
	b.hidden.Store(false)
	_, err = e.client.DisconnectDeviceSession(ctx, &connectorv1.DisconnectDeviceSessionRequest{
		Name: "deviceSessions/" + idgen.New().String(), RequestId: req.GetRequestId(),
	})
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	assert.Contains(t, errorx.From(err).Metadata(), "field.request_id")

	// 已知未执行时同一个请求可以重试，结果未知时同一个请求只能重放。
	req.RequestId = uuid.NewString()
	for i, tc := range []struct {
		outcome biz.Outcome
		reason  string
	}{{biz.Rejected, errorx.ReasonUnavailable}, {biz.Timeout, errorx.ReasonTimeout}} {
		rid := idgen.New().String()
		b.outcomes <- tc.outcome
		_, err = e.client.DisconnectDeviceSession(metadata.AppendToOutgoingContext(ctx, grpcx.HeaderRequestID, rid), req)
		require.Equal(t, tc.reason, errorx.ReasonOf(err))
		e.assertAudit(t, stream, uint64(3+2*i), rid, tc.reason)
	}
	_, err = e.client.DisconnectDeviceSession(ctx, req)
	require.ErrorIs(t, err, admin.ErrTimeout)
	assert.Equal(t, int64(3), b.calls.Load())
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(6), info.State.Msgs)
	assert.InDelta(t, 1, e.failedAudits(t), 0)
	// 只剩一条消息的空间。第一条写入后，再次发布会被流的 DiscardNew 策略拒绝。
	info.Config.MaxMsgs = 7
	_, err = e.mq.JetStream().UpdateStream(ctx, info.Config)
	require.NoError(t, err)
	b.outcomes <- biz.Done
	req.RequestId = uuid.NewString()
	for range 2 {
		result, err := e.client.DisconnectDeviceSession(ctx, req)
		require.NoError(t, err, "结果审计不可用时仍返回实际断开结果")
		assert.Equal(t, b.current.Epoch, result.GetDeviceSession().GetEpoch())
	}
	assert.Equal(t, int64(4), b.calls.Load())
	msg, err := stream.GetMsg(ctx, 7)
	require.NoError(t, err)
	assert.Equal(t, "audit.connector.device_session.disconnect_requested", msg.Subject)
	assert.InDelta(t, 2, e.failedAudits(t), 0)
}

func (e adminStack) cancelAndRetry(ctx context.Context, t *testing.T, req *connectorv1.DisconnectDeviceSessionRequest,
) {
	t.Helper()
	current, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := e.client.DisconnectDeviceSession(current, req)
		done <- err
	}()
	select {
	case c := <-e.backend.started:
		assert.Equal(t, biz.Control{
			Action: biz.KickDevice, TenantID: e.backend.current.TenantID,
			DeviceID: e.backend.current.DeviceID, Reason: "kicked",
		}, c)
	case err := <-done:
		t.Fatalf("节点控制前 RPC 已结束 %v", err)
	}
	cancel()
	require.Error(t, <-done)
	_, err := e.client.DisconnectDeviceSession(ctx, req)
	require.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))
	e.backend.outcomes <- biz.Done
	require.Eventually(t, func() bool {
		resp, err := e.client.DisconnectDeviceSession(ctx, req)
		return err == nil && resp.GetDeviceSession().GetEpoch() == e.backend.current.Epoch
	}, 5*time.Second, 10*time.Millisecond)
}

func (e adminStack) assertAudit(t *testing.T, stream jetstream.Stream, seq uint64, rid, reason string) {
	t.Helper()
	for i, action := range []string{"disconnect_requested", "disconnected"} {
		msg, err := stream.GetMsg(t.Context(), seq+uint64(i))
		require.NoError(t, err)
		assert.Equal(t, "audit.connector.device_session."+action, msg.Subject)
		assert.Equal(t, audit.CEType, msg.Header.Get(mq.HeaderType))
		assert.Equal(t, e.caller.TenantID, msg.Header.Get(mq.HeaderTenant))
		var record eventv1.AuditRecord
		require.NoError(t, proto.Unmarshal(msg.Data, &record))
		assert.Equal(t, action, record.GetAction())
		assert.Equal(t, rid, record.GetRequestId())
		assert.Equal(t, e.name, record.GetResourceName())
		assert.Equal(t, "connector.iot/DeviceSession", record.GetResourceType())
		assert.Equal(t, e.caller.ID, record.GetActor().GetId())
		assert.Equal(t, e.caller.TenantID, record.GetTenantId())
		assert.Equal(t, e.caller.SessionID, record.GetSessionId())
		assert.Equal(t, "connector:deviceSession:disconnect", record.GetPermission())
		assert.Equal(t, connectorv1.DeviceSessionService_DisconnectDeviceSession_FullMethodName, record.GetMethod())
		assert.Nil(t, record.GetNewValue())
		if i == 0 {
			fields := record.GetOldValue().GetFields()
			assert.Equal(t, e.name, fields["name"].GetStringValue())
			assert.Equal(t, e.backend.current.ConnectionID, fields["connection_id"].GetStringValue())
			assert.Equal(t, "7", fields["epoch"].GetStringValue())
		}
		if i == 1 && reason != "" {
			assert.Equal(t, eventv1.AuditRecord_RESULT_FAILED, record.GetResult())
			assert.Equal(t, reason, record.GetErrorReason())
		} else {
			assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, record.GetResult())
			assert.Empty(t, record.GetErrorReason())
		}
	}
}

func (e adminStack) failedAudits(t *testing.T) float64 {
	t.Helper()
	families, err := e.metrics.Gather()
	require.NoError(t, err)
	var total float64
	for _, family := range families {
		if family.GetName() != "iot_mq_publish_errors_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "stream" && label.GetValue() == mq.StreamAudit {
					total += m.GetCounter().GetValue()
				}
			}
		}
	}
	return total
}
