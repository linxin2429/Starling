//go:build integration

package server

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/service"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// 本文件是两个消费者（T3）的模块内装配集成测试：device-status 经合成状态事件落库（G4）、慢查询期间状态事件处理不超时
// （第 13 节）；device-dom-product 的核实、墓碑、窗口清理与保留设备（G3 墓碑部分、G7 的 P-N-2 部分）。durable 在共享的
// NATS 上跨测试复用，断言只针对本测试库中的数据与本测试发布的消息。

// consumerEnv 在设备服务环境上加上事件发布与 JetStream 访问。
type consumerEnv struct {
	*devEnv
	pub *mq.Publisher
	js  jetstream.JetStream
}

func newConsumerEnv(t *testing.T, mutate ...func(c *conf.Config)) *consumerEnv {
	t.Helper()
	e := newDevEnv(t, mutate...)
	conn, err := mq.Connect(context.Background(), mq.Config{Servers: []string{natsURL}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	return &consumerEnv{devEnv: e, pub: mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"}), js: js}
}

// publish 发布事件，返回 ce-id。
func (e *consumerEnv) publish(t *testing.T, ev mq.Event) string {
	t.Helper()
	if ev.ID == uuid.Nil {
		ev.ID = idgen.New()
	}
	_, err := e.pub.Publish(t.Context(), ev)
	require.NoError(t, err)
	return ev.ID.String()
}

// status 返回设备 d（devicev1 资源）的合成状态事件。
func (e *consumerEnv) status(tenant, product uuid.UUID, d *devicev1.Device, state eventv1.ConnectivityState,
	epoch int64, at time.Time,
) mq.Event {
	return testutil.StatusEvent(testutil.Status{
		TenantID: tenant, ProductID: product, DeviceID: uuid.MustParse(strings.TrimPrefix(d.GetName(), "devices/")),
		State: state, Epoch: epoch, Reason: "connect", Protocol: eventv1.Protocol_PROTOCOL_MQTT, EventTime: at,
		Partitions: e.cfg.Partitions(),
	})
}

// productDeleted 返回产品删除事件（ce-time 为 at，消息体为 DomainEvent + ProductDeletedPayload）。
func productDeleted(t *testing.T, tenant, product uuid.UUID, key string, at time.Time) mq.Event {
	t.Helper()
	payload, err := anypb.New(&productv1.ProductDeletedPayload{ProductKey: key, DeleteTime: timestamppb.New(at)})
	require.NoError(t, err)
	id := idgen.New()
	return mq.Event{
		Subject: service.ProductDeletedSubject, Type: service.ProductDeletedType, ID: id, Tenant: tenant, Time: at,
		Source: "/iot/product",
		Payload: &eventv1.DomainEvent{
			Id: id.String(), Type: "product.product.deleted", Source: "product", TenantId: tenant.String(),
			AggregateType: "product", AggregateId: product.String(), AggregateVersion: 2, OccurTime: timestamppb.New(at),
			Payload: payload,
		},
	}
}

// metric 返回 /metrics 中某个序列的值（序列不存在为 0）。
func (e *consumerEnv) metric(t *testing.T, series string) float64 {
	t.Helper()
	_, body := e.adminGet(t, "/metrics")
	for line := range strings.SplitSeq(body, "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			require.NoError(t, err)
			return f
		}
	}
	return 0
}

// waitMetric 等待序列的值不小于 want。
func (e *consumerEnv) waitMetric(t *testing.T, series string, want float64) {
	t.Helper()
	require.Eventually(t, func() bool { return e.metric(t, series) >= want }, 30*time.Second, 50*time.Millisecond,
		series)
}

// inDLQ 判断 ce-id 为 ceID 的消息是否已是 dlq.device.<durable> 上最新的一条。
func (e *consumerEnv) inDLQ(t *testing.T, durable, ceID string) bool {
	t.Helper()
	s, err := e.js.Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	msg, err := s.GetLastMsgForSubject(t.Context(), mq.DLQSubject(biz.ServiceName, durable))
	if err != nil {
		return false
	}
	return msg.Header.Get(mq.HeaderID) == ceID
}

func (e *consumerEnv) getDevice(t *testing.T, ctx context.Context, name string) *devicev1.Device { //nolint:revive // 测试辅助
	t.Helper()
	d, err := e.devices.GetDevice(ctx, &devicev1.GetDeviceRequest{Name: name})
	require.NoError(t, err)
	return d
}

// TestStatusConsumer 覆盖 device-status 的装配与落库（第 6.6 节、G4）：合成状态事件写入连接状态与激活时间、不改变 etag，
// 同 epoch 的旧状态被丢弃（stale），不存在的设备计为 ignored，租户不一致的事件计为 invalid 并转入 DLQ。
func TestStatusConsumer(t *testing.T) {
	e := newConsumerEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	dev := e.create(t, ctx, product, "dev-status").GetDevice()
	assert.Equal(t, devicev1.Device_STATE_INACTIVE, dev.GetState())
	t0 := time.Now().UTC().Truncate(time.Millisecond)

	e.publish(t, e.status(tenant, product, dev, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE, 1, t0))
	require.Eventually(t, func() bool {
		return e.getDevice(t, ctx, dev.GetName()).GetState() == devicev1.Device_STATE_OFFLINE
	}, 30*time.Second, 50*time.Millisecond, "OFFLINE 落库且设备已激活")
	// 同 epoch 的 ONLINE 晚到：被合并规则丢弃，但更早的事件时间使激活时间提前
	e.publish(t, e.status(tenant, product, dev, eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, 1,
		t0.Add(-time.Minute)))
	e.waitMetric(t, `iot_device_status_events_total{result="stale",state="online"}`, 1)
	got := e.getDevice(t, ctx, dev.GetName())
	assert.Equal(t, devicev1.Device_STATE_OFFLINE, got.GetState())
	assert.True(t, t0.Add(-time.Minute).Equal(got.GetActivateTime().AsTime()), "激活时间取最早的事件时间")
	assert.Equal(t, dev.GetEtag(), got.GetEtag(), "状态更新不改变 etag")
	assert.Equal(t, "mqtt", got.GetConnectivity().GetProtocol())
	assert.Equal(t, "connect", got.GetConnectivity().GetReason())

	e.publish(t, e.status(tenant, product, dev, eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, 2, t0.Add(time.Hour)))
	require.Eventually(t, func() bool {
		return e.getDevice(t, ctx, dev.GetName()).GetState() == devicev1.Device_STATE_ONLINE
	}, 30*time.Second, 50*time.Millisecond, "新 epoch 覆盖")
	var createdBy string
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT updated_by FROM device_connectivity WHERE device_id = $1`,
		strings.TrimPrefix(dev.GetName(), "devices/")).Scan(&createdBy))
	assert.Equal(t, "system:device", createdBy)

	ghost := &devicev1.Device{Name: "devices/" + idgen.New().String()}
	ignored := e.metric(t, `iot_device_status_events_total{result="ignored",state="online"}`)
	e.publish(t, e.status(tenant, product, ghost, eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, 1, t0))
	e.waitMetric(t, `iot_device_status_events_total{result="ignored",state="online"}`, ignored+1)

	forged := e.status(tenant, product, dev, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE, 9, t0)
	body, ok := forged.Payload.(*eventv1.DeviceEvent)
	require.True(t, ok)
	body.TenantId = idgen.New().String() // 消息体的租户与 ce-tenant、subject 不一致
	id := e.publish(t, forged)
	e.waitMetric(t, `iot_device_status_events_total{result="invalid",state="unknown"}`, 1)
	require.Eventually(t, func() bool { return e.inDLQ(t, statusDurable, id) }, 30*time.Second, 50*time.Millisecond,
		"租户不一致的状态事件进入 DLQ")
	assert.Equal(t, devicev1.Device_STATE_ONLINE, e.getDevice(t, ctx, dev.GetName()).GetState(), "伪造事件不改变状态")
}

// TestStatusUnderSlowQueries 覆盖第 13 节的慢查询隔离中状态事件的部分（T2 移交，构造方式同 TestSlowQueryIsolation）：两个
// 租户各自以超出名额的并发持续发出慢查询、占满查询池时，第三个租户的状态事件在 HandlerTimeout（10s）内落库，没有处理超时
// 引起的重投或死信（状态事件只用业务池）。
func TestStatusUnderSlowQueries(t *testing.T) {
	e := newConsumerEnv(t, func(c *conf.Config) { c.QueryDB.MaxConns = 4 })
	noisy := []uuid.UUID{idgen.New(), idgen.New()}
	for _, tenant := range noisy {
		e.seedBulk(t, tenant, 150000)
	}
	quiet := idgen.New()
	product := e.putProduct(quiet, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	quietCtx := e.user(t, quiet, "", principal.ScopeAll)
	dev := e.create(t, quietCtx, product, "dev-quiet").GetDevice()
	deviceID := strings.TrimPrefix(dev.GetName(), "devices/")

	load := startBackground(t)
	var mu sync.Mutex
	codes := map[string]int{}
	for _, tenant := range noisy {
		ctx := e.user(t, tenant, "", principal.ScopeAll)
		for range 3 { // 每个租户 3 个并发，超过每租户 2 个的名额
			load.Go(func() {
				_, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{Filter: slowFilter})
				_, reason, md := errInfo(err)
				mu.Lock()
				codes[reason]++
				mu.Unlock()
				if reason == errorx.ReasonRateLimited {
					load.backoff(md)
				}
			})
		}
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return codes[errorx.ReasonRateLimited] > 0 && codes[""] > 0
	}, 60*time.Second, 50*time.Millisecond, "慢查询已占满名额")

	naks := e.metric(t, `iot_mq_messages_handled_total{consumer="device-status",result="nak"}`)
	var slowest time.Duration
	states := []eventv1.ConnectivityState{
		eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE,
	}
	for epoch := int64(1); epoch <= 10; epoch++ {
		start := time.Now()
		e.publish(t, e.status(quiet, product, dev, states[epoch%2], epoch, start))
		require.Eventually(t, func() bool {
			var got int64
			err := e.admin.QueryRow(t.Context(), `SELECT epoch FROM device_connectivity WHERE device_id = $1`, deviceID).
				Scan(&got)
			return err == nil && got == epoch
		}, statusHandlerTimeout, 20*time.Millisecond, "状态事件在 HandlerTimeout 内落库")
		slowest = max(slowest, time.Since(start))
	}
	load.Stop()
	assert.InDelta(t, naks, e.metric(t, `iot_mq_messages_handled_total{consumer="device-status",result="nak"}`), 0,
		"没有处理失败的重投")
	assert.Zero(t, e.metric(t, `iot_mq_dlq_messages_total{consumer="device-status",reason="max_deliver",svc="device"}`))
	t.Logf("慢查询期间状态事件的最长落库耗时 %s；慢查询租户的结果分布：%v", slowest, codes)
}

// pdFixture 是产品删除用例的数据：产品下 3 台窗口内的设备与 2 台窗口之前创建的设备。
type pdFixture struct {
	tenant, product uuid.UUID
	ctx             context.Context
	recent, old     []*devicev1.Device
}

func (e *consumerEnv) newPDFixture(t *testing.T) *pdFixture {
	t.Helper()
	f := &pdFixture{tenant: idgen.New()}
	f.product = e.putProduct(f.tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	f.ctx = e.user(t, f.tenant, "", principal.ScopeAll)
	for i := range 3 {
		f.recent = append(f.recent, e.create(t, f.ctx, f.product, fmt.Sprintf("recent-%02d", i)).GetDevice())
	}
	for i := range 2 {
		d := e.create(t, f.ctx, f.product, fmt.Sprintf("old-%02d", i)).GetDevice()
		_, err := e.admin.Exec(t.Context(), `UPDATE device SET created_at = now() - interval '1 hour' WHERE id = $1`,
			strings.TrimPrefix(d.GetName(), "devices/"))
		require.NoError(t, err)
		f.old = append(f.old, d)
	}
	return f
}

// deleted 返回设备是否已软删除。
func (e *consumerEnv) deleted(t *testing.T, d *devicev1.Device) bool {
	t.Helper()
	return e.row(t, d.GetName()).Deleted
}

// tombstoned 返回产品是否已有墓碑。
func (e *consumerEnv) tombstoned(t *testing.T, product uuid.UUID) bool {
	t.Helper()
	var tomb bool
	err := e.admin.QueryRow(t.Context(), `SELECT tombstone_time IS NOT NULL FROM device_product_state
WHERE product_id = $1`, product).Scan(&tomb)
	require.NoError(t, err)
	return tomb
}

// updatedBy 返回设备行的 updated_by。
func (e *consumerEnv) updatedBy(t *testing.T, d *devicev1.Device) string {
	t.Helper()
	var by string
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT updated_by FROM device WHERE id = $1`,
		strings.TrimPrefix(d.GetName(), "devices/")).Scan(&by))
	return by
}

// deviceCount 返回租户用量中的设备数。
func (e *consumerEnv) deviceCount(t *testing.T, tenant uuid.UUID) int {
	t.Helper()
	var n int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT device_count FROM device_tenant_usage WHERE tenant_id = $1`,
		tenant).Scan(&n))
	return n
}

// deleteCauses 返回租户 outbox 中 device.deleted 事件的删除原因（按写入顺序）。
func (e *consumerEnv) deleteCauses(t *testing.T, tenant uuid.UUID) []devicev1.DeviceDeletedPayload_Cause {
	t.Helper()
	rows, err := e.admin.Query(t.Context(), `SELECT payload FROM mq_outbox WHERE tenant_id = $1
AND subject = 'dom.device.device.deleted' ORDER BY created_at, id`, tenant)
	require.NoError(t, err)
	raws, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(t, err)
	out := make([]devicev1.DeviceDeletedPayload_Cause, 0, len(raws))
	for _, raw := range raws {
		var ev eventv1.DomainEvent
		require.NoError(t, proto.Unmarshal(raw, &ev))
		var p devicev1.DeviceDeletedPayload
		require.NoError(t, ev.GetPayload().UnmarshalTo(&p))
		if p.GetCause() == devicev1.DeviceDeletedPayload_CAUSE_PRODUCT_DELETED {
			assert.Equal(t, "device", ev.GetActor().GetId(), "墓碑清理的操作者为 system:device")
		}
		out = append(out, p.GetCause())
	}
	return out
}

// countSubject 返回租户 outbox 中某个 subject 的记录数。
func (e *consumerEnv) countSubject(t *testing.T, tenant uuid.UUID, subject string) int {
	t.Helper()
	var n int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*) FROM mq_outbox WHERE tenant_id = $1 AND subject = $2`,
		tenant, subject).Scan(&n))
	return n
}

// TestProductDeletedConsumer 覆盖 device-dom-product（第 6.5 节）：对仍存在的产品伪造的删除事件不产生墓碑、进入 DLQ；
// 产品删除后写墓碑、只删除窗口内的设备（发布 CAUSE_PRODUCT_DELETED 的三种事件、扣减用量），窗口之前的设备保留并计数；
// 之后建设备被拒；墓碑产品下用户删除保留设备成功（G3），重投删除事件后保留设备计数不再增长。
func TestProductDeletedConsumer(t *testing.T) {
	e := newConsumerEnv(t)
	f := e.newPDFixture(t)
	const cleaned = `iot_device_product_deletions_total{result="cleaned"}`
	const retained = `iot_device_product_tombstone_retained_devices_total`

	// 伪造：产品仍存在
	forged := e.publish(t, productDeleted(t, f.tenant, f.product, "a1B2c3D4e5F", time.Now()))
	e.waitMetric(t, `iot_device_product_deletions_total{result="unverified"}`, 1)
	require.Eventually(t, func() bool { return e.inDLQ(t, productDeletedDurable, forged) }, 30*time.Second,
		50*time.Millisecond, "伪造的删除事件进入 DLQ")
	assert.False(t, e.tombstoned(t, f.product), "未通过核实不写墓碑")
	for _, d := range append(f.recent, f.old...) {
		assert.False(t, e.deleted(t, d))
	}

	// 产品确已删除
	e.product.remove(f.product.String())
	before, retainedBefore := e.metric(t, cleaned), e.metric(t, retained)
	e.publish(t, productDeleted(t, f.tenant, f.product, "a1B2c3D4e5F", time.Now()))
	e.waitMetric(t, cleaned, before+1)
	assert.True(t, e.tombstoned(t, f.product))
	for _, d := range f.recent {
		assert.True(t, e.deleted(t, d), "窗口内的设备被删除")
		assert.Empty(t, e.row(t, d.GetName()).Cipher, "删除后不再有密文")
		assert.Equal(t, "system:device", e.updatedBy(t, d), "软删除的写入主体为 system:device")
	}
	for _, d := range f.old {
		assert.False(t, e.deleted(t, d), "窗口之前的设备保留")
	}
	assert.Equal(t, 2, e.deviceCount(t, f.tenant), "用量减去删除的 3 台")
	assert.Equal(t, []devicev1.DeviceDeletedPayload_Cause{
		devicev1.DeviceDeletedPayload_CAUSE_PRODUCT_DELETED, devicev1.DeviceDeletedPayload_CAUSE_PRODUCT_DELETED,
		devicev1.DeviceDeletedPayload_CAUSE_PRODUCT_DELETED,
	}, e.deleteCauses(t, f.tenant))
	assert.Equal(t, 3, e.countSubject(t, f.tenant, "dom.device.device.access_revoked"))
	assert.Equal(t, 3, e.countSubject(t, f.tenant, "audit.device.device.deleted"))
	assert.InDelta(t, retainedBefore+2, e.metric(t, retained), 0, "保留设备计数恰为窗口之前的 2 台")
	assert.InDelta(t, 3, e.metric(t, `iot_device_devices_deleted_total{cause="product_deleted"}`), 0)

	_, err := e.devices.CreateDevice(f.ctx, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
		Product: "products/" + f.product.String(), DeviceName: "after-tombstone",
	}})
	assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", reasonOfErr(err), "墓碑之后建设备被拒")

	// G3：墓碑产品下删除保留设备成功，发布 CAUSE_USER 与 access_revoked，用量减 1
	for i, d := range f.old {
		_, err := e.devices.DeleteDevice(f.ctx, &devicev1.DeleteDeviceRequest{Name: d.GetName()})
		require.NoError(t, err)
		assert.Equal(t, 1-i, e.deviceCount(t, f.tenant))
	}
	causes := e.deleteCauses(t, f.tenant)
	require.Len(t, causes, 5)
	assert.Equal(t, devicev1.DeviceDeletedPayload_CAUSE_USER, causes[3])
	assert.Equal(t, devicev1.DeviceDeletedPayload_CAUSE_USER, causes[4])
	assert.Equal(t, 5, e.countSubject(t, f.tenant, "dom.device.device.access_revoked"))

	// 重投（如 DLQ 重放）：墓碑不变，没有保留设备，计数不再增长
	kept := e.metric(t, retained)
	before = e.metric(t, cleaned)
	e.publish(t, productDeleted(t, f.tenant, f.product, "a1B2c3D4e5F", time.Now().Add(time.Hour)))
	e.waitMetric(t, cleaned, before+1)
	assert.InDelta(t, kept, e.metric(t, retained), 0, "保留设备计数不再增长")
	assert.Len(t, e.deleteCauses(t, f.tenant), 5, "重投不重复删除")
}

// TestProductDeletedForgedKey 覆盖按 productKey 的核实（第 6.5 节「核实」）：伪造事件以随机产品 ID 配上同租户在用、尚未
// 建过设备（没有产品状态行）的产品 P 的 productKey，按 ID 核实为 PRODUCT_NOT_FOUND，但按键核实仍属于 P：计为 unverified、
// 进入 DLQ、不建产品状态行；之后在 P 下建设备成功、P 没有墓碑。
func TestProductDeletedForgedKey(t *testing.T) {
	e := newConsumerEnv(t)
	tenant := idgen.New()
	const key = "z9Y8x7W6v5U"
	victim := e.putProduct(tenant, key, productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	const unverified = `iot_device_product_deletions_total{result="unverified"}`

	before := e.metric(t, unverified)
	forged := e.publish(t, productDeleted(t, tenant, idgen.New(), key, time.Now()))
	e.waitMetric(t, unverified, before+1)
	require.Eventually(t, func() bool { return e.inDLQ(t, productDeletedDurable, forged) }, 30*time.Second,
		50*time.Millisecond, "伪造的删除事件进入 DLQ")
	var rows int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*) FROM device_product_state WHERE tenant_id = $1`,
		tenant).Scan(&rows))
	assert.Zero(t, rows, "不建产品状态行，不抢占 productKey")

	e.create(t, ctx, victim, "after-forged")
	assert.False(t, e.tombstoned(t, victim), "被冒用 productKey 的产品没有墓碑")
}

// TestProductDeletionRacesCreate 覆盖第 6.1、6.5 节的竞态（G7 的 P-N-2 部分）：建设备持续进行时处理产品删除事件，产品缓存
// 仍认为产品存在，竞态由产品状态行串行化：墓碑之前提交的设备都在窗口内被删除，之后的建设备返回 DEVICE_PRODUCT_NOT_FOUND，
// 最终没有挂在墓碑产品下的未删除设备。
func TestProductDeletionRacesCreate(t *testing.T) {
	e := newConsumerEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	e.create(t, ctx, product, "seed-0001") // 产品配置进入缓存，之后删除替身中的产品不影响建设备的快速判断

	load := startBackground(t)
	var mu sync.Mutex
	results := map[string]int{}
	var n int64
	var nmu sync.Mutex
	for range 3 {
		load.Go(func() {
			nmu.Lock()
			n++
			name := fmt.Sprintf("race-%06d", n)
			nmu.Unlock()
			_, err := e.devices.CreateDevice(ctx, &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
				Product: "products/" + product.String(), DeviceName: name,
			}})
			mu.Lock()
			results[reasonOfErr(err)]++
			mu.Unlock()
		})
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return results[""] >= 20
	}, 30*time.Second, 20*time.Millisecond, "建设备在进行")

	e.product.remove(product.String())
	before := e.metric(t, `iot_device_product_deletions_total{result="cleaned"}`)
	e.publish(t, productDeleted(t, tenant, product, "a1B2c3D4e5F", time.Now()))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return results["DEVICE_PRODUCT_NOT_FOUND"] >= 10
	}, 30*time.Second, 20*time.Millisecond, "墓碑之后建设备被拒")
	load.Stop()
	e.waitMetric(t, `iot_device_product_deletions_total{result="cleaned"}`, before+1)

	var alive, total int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE deleted_at IS NULL), count(*)
FROM device WHERE product_id = $1`, product).Scan(&alive, &total))
	assert.Zero(t, alive, "没有挂在墓碑产品下的新设备")
	assert.Equal(t, results[""]+1, total, "成功创建的设备都被删除")
	assert.Equal(t, 0, e.deviceCount(t, tenant))
	for reason := range results {
		assert.Contains(t, []string{"", "DEVICE_PRODUCT_NOT_FOUND"}, reason, "建设备只有成功与墓碑拒绝两种结果")
	}
	t.Logf("建设备结果分布：%v", results)
}

// TestStatusConsumerTwoReplicas 在同一设备、同一分区上让两个副本各以并发 2 处理乱序和重复事件。
// 串行按设计的合并规则计算最终状态和最早激活时间，与全部 ACK 后的结果比较。
func TestStatusConsumerTwoReplicas(t *testing.T) {
	e := newConsumerEnv(t)
	cfg := *e.cfg
	h, err := New(t.Context(), &cfg)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(t.Context())
	replica := &testEnv{handle: h, cancel: cancel, done: make(chan error, 1)}
	go func() { replica.done <- h.Run(runCtx) }()
	t.Cleanup(replica.stop)
	require.Eventually(t, func() bool {
		if h.AdminAddr() == "" {
			return false
		}
		status, _ := replica.adminGet(t, "/readyz")
		return status == http.StatusOK
	}, 30*time.Second, 50*time.Millisecond)

	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	dev := e.create(t, ctx, product, "dev-random").GetDevice()
	deviceID := uuid.MustParse(strings.TrimPrefix(dev.GetName(), "devices/"))
	p := mq.Partition(deviceID, cfg.Partitions())
	durable, err := e.js.Consumer(ctx, mq.PartitionStreamName(mq.StreamEvents, p), statusDurable)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, getErr := durable.Info(ctx)
		return getErr == nil && info.Config.MaxAckPending == 512 && info.NumWaiting >= 2
	}, 30*time.Second, 50*time.Millisecond, "两个副本均能拉取同一分区")
	require.Equal(t, 2, conf.StatusConcurrencyPerPartition)
	assertShuffledStatus(t, e, tenant, product, dev, durable)
	const stale = `iot_device_status_events_total{result="stale",state="online"}`
	e.waitMetric(t, stale, 1)
	second := &consumerEnv{devEnv: &devEnv{testEnv: replica}}
	second.waitMetric(t, stale, 1)
}

func assertShuffledStatus(t *testing.T, e *consumerEnv, tenant, product uuid.UUID,
	dev *devicev1.Device, durable jetstream.Consumer,
) {
	t.Helper()
	type item struct {
		epoch int64
		state biz.ConnState
		wire  eventv1.ConnectivityState
		at    time.Time
	}
	t0 := time.Now().UTC().Truncate(time.Millisecond)
	var items []item
	for epoch := int64(1); epoch <= 80; epoch++ {
		at := t0.Add(time.Duration(epoch) * time.Second)
		batch := []item{
			{epoch, biz.ConnOnline, eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, at},
			{epoch, biz.ConnSleeping, eventv1.ConnectivityState_CONNECTIVITY_STATE_SLEEP, at.Add(time.Millisecond)},
			{epoch, biz.ConnOffline, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE, at.Add(2 * time.Millisecond)},
		}
		items = append(items, batch...)
		items = append(items, batch...)
	}
	rng := rand.New(rand.NewPCG(31, 97)) // 固定种子重现乱序
	rng.Shuffle(len(items), func(i, j int) { items[i], items[j] = items[j], items[i] })
	var want item
	earliest := items[0].at
	for _, ev := range items {
		if biz.StatusSupersedes(want.epoch, want.state, ev.epoch, ev.state) {
			want = ev
		}
		if ev.at.Before(earliest) {
			earliest = ev.at
		}
		e.publish(t, e.status(tenant, product, dev, ev.wire, ev.epoch, ev.at))
	}
	require.Eventually(t, func() bool {
		info, err := durable.Info(t.Context())
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0
	}, 30*time.Second, 50*time.Millisecond)
	got := e.getDevice(t, e.user(t, tenant, "", principal.ScopeAll), dev.GetName())
	assert.Equal(t, want.epoch, got.GetConnectivity().GetEpoch())
	assert.Equal(t, "STATE_"+strings.ToUpper(string(want.state)), got.GetConnectivity().GetState().String())
	assert.True(t, got.GetConnectivity().GetChangeTime().AsTime().Equal(want.at))
	assert.True(t, got.GetActivateTime().AsTime().Equal(earliest))
	assert.Equal(t, dev.GetEtag(), got.GetEtag())
}
