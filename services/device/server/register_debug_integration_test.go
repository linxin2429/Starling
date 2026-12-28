//go:build integration

package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

const (
	debugProductKey = "a1B2c3D4e5F"
	debugDeviceName = "dev-debug"
	debugProperty   = "/sys/" + debugProductKey + "/" + debugDeviceName + "/thing/property/post"
	debugPayload    = "private-debug-payload"
)

// TestDebugDevice 注入真实 UPLINK 分区，核对头、信封、审计、调用主体、数据范围以及自定义 Topic 回源。
func TestDebugDevice(t *testing.T) {
	e := newConsumerEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, debugProductKey, productv1.NodeType_NODE_TYPE_GATEWAY)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-12345678901234567890123456789012-0123456789abcdef-01")
	dev := e.create(t, ctx, product, debugDeviceName).GetDevice()
	req := &devicev1.DebugDeviceRequest{Name: dev.GetName(), Topic: debugProperty, Payload: []byte(debugPayload)}
	res, err := e.devices.DebugDevice(ctx, req)
	require.NoError(t, err)
	mid := uuid.MustParse(res.GetMid())
	at, ok := idgen.Timestamp(mid)
	require.True(t, ok)
	id := uuid.MustParse(strings.TrimPrefix(dev.GetName(), "devices/"))
	p := mq.Partition(id, e.cfg.Partitions())
	stream, err := e.js.Stream(ctx, mq.PartitionStreamName(mq.StreamUplink, p))
	require.NoError(t, err)
	msg, err := stream.GetLastMsgForSubject(ctx, mq.UplinkSimSubject(p))
	require.NoError(t, err)
	assert.Equal(t, mq.UplinkSimSubject(p), msg.Subject)
	for key, want := range map[string]string{
		mq.HeaderID: res.GetMid(), mq.HeaderMsgID: res.GetMid(), mq.HeaderType: mq.CETypeUplinkReceived,
		mq.HeaderTime: at.Format(mq.TimeLayout), mq.HeaderSource: "/iot/device", mq.HeaderTenant: tenant.String(),
		mq.HeaderSpecVersion: mq.SpecVersion, mq.HeaderContentType: mq.ContentTypeProto,
	} {
		assert.Equal(t, want, msg.Header.Get(key), key)
	}
	assert.NotEmpty(t, msg.Header.Get(mq.HeaderTraceparent))
	var ev eventv1.UplinkEnvelope
	require.NoError(t, proto.Unmarshal(msg.Data, &ev))
	require.NoError(t, protovalidate.Validate(&ev))
	assert.Equal(t, res.GetMid(), ev.GetMid())
	assert.Equal(t, tenant.String(), ev.GetTenantId())
	assert.Equal(t, product.String(), ev.GetProductId())
	assert.Equal(t, id.String(), ev.GetDeviceId())
	assert.Equal(t, debugProductKey, ev.GetProductKey())
	assert.Equal(t, debugDeviceName, ev.GetDeviceName())
	assert.Equal(t, debugProperty, ev.GetTopic())
	assert.Equal(t, req.GetPayload(), ev.GetPayload())
	assert.Equal(t, at, ev.GetReceiveTime().AsTime())
	assert.True(t, ev.GetSimulated())
	assert.Empty(t, ev.GetGatewayId())
	assert.Empty(t, ev.GetNode())
	assert.Empty(t, ev.GetConnectionId())
	assert.Zero(t, ev.GetEpoch())

	audits := debugAudits(t, e.devEnv, tenant)
	require.Len(t, audits, 1)
	assertDebugAudit(t, audits[0], req, res.GetMid(), "")
	assertDebugPrincipals(t, e.devEnv, tenant, req)
	// 不发失效广播。先前读取的 revision 1 没有该 Topic，只有按 ID 回源才能拿到 revision 2。
	e.product.put(&productv1.ProductConfig{
		TenantId: tenant.String(), ProductId: product.String(), ProductKey: debugProductKey,
		NodeType: productv1.NodeType_NODE_TYPE_GATEWAY, Revision: 2,
		TopicClasses: []*productv1.TopicClass{{Path: "data/new", Access: productv1.TopicClass_ACCESS_PUB}},
	})
	req.Topic = "/" + debugProductKey + "/" + debugDeviceName + "/user/data/new"
	before := len(e.product.seenCallers())
	_, err = e.devices.DebugDevice(ctx, req)
	require.NoError(t, err)
	require.Len(t, e.product.seenCallers(), before+1)
	req.Topic += "/absent"
	_, err = e.devices.DebugDevice(ctx, req)
	_, reason, md := errInfo(err)
	assert.Equal(t, "DEVICE_DEBUG_TOPIC_NOT_ALLOWED", reason)
	assert.Equal(t, req.GetTopic(), md["topic"])
	require.Len(t, e.product.seenCallers(), before+1, "同一产品的复核被限频")
	req.Topic = "/sys/" + debugProductKey + "/sub-0001/thing/property/post"
	_, err = e.devices.DebugDevice(ctx, req)
	assert.Equal(t, "DEVICE_DEBUG_TOPIC_NOT_ALLOWED", reasonOfErr(err))
	assert.Equal(t, devicev1.Device_STATE_INACTIVE, e.getDevice(t, ctx, dev.GetName()).GetState())
	_, err = e.devices.DisableDevice(ctx, &devicev1.DisableDeviceRequest{Name: req.GetName()})
	require.NoError(t, err)
	_, err = e.devices.DebugDevice(ctx, req)
	assert.Equal(t, "DEVICE_DISABLED", reasonOfErr(err))
	assert.Len(t, debugAudits(t, e.devEnv, tenant), 4, "只有四次成功注入写入审计")
}

func assertDebugPrincipals(t *testing.T, e *devEnv, tenant uuid.UUID, req *devicev1.DebugDeviceRequest) {
	t.Helper()
	appCtx := e.as(t, &principal.Principal{
		Type: principal.TypeApp, ID: idgen.New().String(), TenantID: tenant.String(), Roles: []string{"device_admin"},
		Scopes: []string{"device:device:debug"}, DataScope: principal.ScopeAll,
	})
	delegated := e.as(t, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.New().String(), TenantID: tenant.String(), HomeTenantID: biz.PlatformTenantID.String(),
		PlatformAdmin: true, Roles: []string{"device_admin"}, DataScope: principal.ScopeAll,
	})
	for _, invalid := range [][]byte{nil, make([]byte, 65537)} {
		req.Payload = invalid
		_, err := e.devices.DebugDevice(appCtx, req)
		assert.Equal(t, errorx.ReasonInvalidArgument, reasonOfErr(err))
	}
	req.Payload = []byte{0}
	_, err := e.devices.DebugDevice(appCtx, req)
	require.NoError(t, err)
	req.Payload = make([]byte, 65536)
	_, err = e.devices.DebugDevice(delegated, req)
	require.NoError(t, err)
	req.Payload = []byte(debugPayload)
	for _, ctx := range []context.Context{
		e.user(t, tenant, "", principal.ScopeSelf),
		e.user(t, idgen.New(), "", principal.ScopeAll),
	} {
		_, err = e.devices.DebugDevice(ctx, req)
		assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err))
	}
}

// TestDebugDevicePublishFailures 在独立 JetStream 中依次填满、删除对应流，验证失败语义与两条审计。
func TestDebugDevicePublishFailures(t *testing.T) {
	url := startBareNATS(t)
	streams := requiredStreams(mq.DefaultPartitions)
	require.NoError(t, ensureStreams(t.Context(), url, streams...))
	nc, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	e := newDevEnv(t, func(c *conf.Config) {
		c.NATS.Servers = []string{url}
	})
	// 启动时会核对流的部署配置，因此就绪后再收紧容量。
	for _, cfg := range streams {
		if !strings.HasPrefix(cfg.Name, mq.StreamUplink+"_") {
			continue
		}
		stream, getErr := js.Stream(t.Context(), cfg.Name)
		require.NoError(t, getErr)
		limited := stream.CachedInfo().Config
		limited.MaxMsgs = 1
		_, getErr = js.UpdateStream(t.Context(), limited)
		require.NoError(t, getErr)
	}
	tenant := idgen.New()
	product := e.putProduct(tenant, debugProductKey, productv1.NodeType_NODE_TYPE_SUB_DEVICE)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	dev := e.create(t, ctx, product, debugDeviceName).GetDevice()
	req := &devicev1.DebugDeviceRequest{Name: dev.GetName(), Topic: debugProperty, Payload: []byte(debugPayload)}
	// 暂时禁止写入请求审计。随后首次成功注入能填满容量为 1 的流，证明审计提交失败没有投递。
	_, err = e.admin.Exec(t.Context(), `ALTER TABLE mq_outbox ADD CONSTRAINT reject_debug
CHECK (subject <> 'audit.device.device.debug_requested') NOT VALID`)
	require.NoError(t, err)
	_, err = e.devices.DebugDevice(ctx, req)
	require.Equal(t, errorx.ReasonUnavailable, reasonOfErr(err))
	assert.Empty(t, debugAudits(t, e, tenant))
	_, err = e.admin.Exec(t.Context(), "ALTER TABLE mq_outbox DROP CONSTRAINT reject_debug")
	require.NoError(t, err)
	first, err := e.devices.DebugDevice(ctx, req)
	require.NoError(t, err)
	_, err = e.devices.DebugDevice(ctx, req)
	_, reason, md := errInfo(err)
	assert.Equal(t, errorx.ReasonUnavailable, reason)
	assert.Empty(t, md["mid"])
	p := mq.Partition(uuid.MustParse(strings.TrimPrefix(dev.GetName(), "devices/")), e.cfg.Partitions())
	stream := mq.PartitionStreamName(mq.StreamUplink, p)
	require.NoError(t, js.DeleteStream(ctx, stream))
	_, err = e.devices.DebugDevice(ctx, req)
	_, reason, md = errInfo(err)
	assert.Equal(t, errorx.ReasonTimeout, reason)
	require.NotEmpty(t, md["mid"])
	audits := debugAudits(t, e, tenant)
	require.Len(t, audits, 5)
	rejectedMID := audits[1].GetNewValue().GetFields()["mid"].GetStringValue()
	assert.NotEqual(t, first.GetMid(), rejectedMID)
	assert.NotEqual(t, md["mid"], rejectedMID)
	assertDebugAudit(t, audits[0], req, first.GetMid(), "")
	assertDebugAudit(t, audits[1], req, rejectedMID, "")
	assertDebugAudit(t, audits[2], req, rejectedMID, errorx.ReasonUnavailable)
	assertDebugAudit(t, audits[3], req, md["mid"], "")
	assertDebugAudit(t, audits[4], req, md["mid"], errorx.ReasonTimeout)
}

func TestDebugDeviceRateLimit(t *testing.T) {
	e := newDevEnv(t, func(c *conf.Config) {
		c.RateLimit.Debug.Rate, c.RateLimit.Debug.Burst, c.RateLimit.Debug.Period = 1, 1, time.Minute
	})
	tenant := idgen.New()
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	req := &devicev1.DebugDeviceRequest{
		Name: "devices/" + idgen.New().String(), Topic: debugProperty, Payload: []byte{0x81},
	}
	_, err := e.devices.DebugDevice(ctx, req)
	assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err))
	_, err = e.devices.DebugDevice(ctx, req)
	_, reason, md := errInfo(err)
	assert.Equal(t, errorx.ReasonRateLimited, reason)
	assert.NotEmpty(t, md["retry_after_ms"])
	_, err = e.devices.DebugDevice(e.user(t, idgen.New(), "", principal.ScopeAll), req)
	assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err))
	assert.Empty(t, debugAudits(t, e, tenant))
	_, metrics := e.adminGet(t, "/metrics")
	assert.Contains(t, metrics, `limiter="device_debug"`)
}

func debugAudits(t *testing.T, e *devEnv, tenant uuid.UUID) []*eventv1.AuditRecord {
	t.Helper()
	rows, err := e.admin.Query(t.Context(), `SELECT payload FROM mq_outbox
WHERE tenant_id = $1 AND subject IN ('audit.device.device.debug_requested', 'audit.device.device.debug_failed')
ORDER BY created_at, id`, tenant)
	require.NoError(t, err)
	raw, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(t, err)
	out := make([]*eventv1.AuditRecord, 0, len(raw))
	for _, payload := range raw {
		assert.NotContains(t, string(payload), debugPayload)
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(payload, rec))
		out = append(out, rec)
	}
	return out
}

func assertDebugAudit(t *testing.T, rec *eventv1.AuditRecord, req *devicev1.DebugDeviceRequest, mid, reason string) {
	t.Helper()
	assert.Equal(t, req.GetName(), rec.GetResourceName())
	assert.Equal(t, devicev1.DeviceService_DebugDevice_FullMethodName, rec.GetMethod())
	assert.Equal(t, "device:device:debug", rec.GetPermission())
	assert.Equal(t, map[string]any{
		"mid": mid, "topic": req.GetTopic(), "payload_size_bytes": float64(len(req.GetPayload())),
	}, rec.GetNewValue().AsMap())
	assert.Equal(t, reason, rec.GetErrorReason())
	if reason != "" {
		assert.Equal(t, "debug_failed", rec.GetAction())
		assert.Equal(t, eventv1.AuditRecord_RESULT_FAILED, rec.GetResult())
	} else {
		assert.Equal(t, "debug_requested", rec.GetAction())
		assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, rec.GetResult())
	}
}
