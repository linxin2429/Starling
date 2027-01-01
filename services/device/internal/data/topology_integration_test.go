//go:build integration

package data_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

type topologyEnv struct {
	*deviceEnv
	svc            *service.DeviceService
	uc             *biz.DeviceUsecase
	ctx            context.Context
	tenant         uuid.UUID
	gateway, other *biz.Device
	members        []*biz.Device
	clock          *clock.Fake
	limitErr       error
}

func newTopology(t *testing.T, n int) *topologyEnv {
	t.Helper()
	tenant, gwProduct, memberProduct := idgen.New(), idgen.New(), idgen.New()
	e := newDeviceEnv(t)
	members := make([]*biz.Device, n)
	gateway := newDevice(tenant, gwProduct, "gateway01", "gateway")
	for i := range members {
		if i == n/2 {
			gateway.ID = idgen.New()
		}
		members[i] = newDevice(tenant, memberProduct, "member01", fmt.Sprintf("sensor-%04d", i))
	}
	members[0].Enabled = false
	members[0].OrgID = idgen.New()
	members = e.insert(t, members...)
	other := newDevice(tenant, gwProduct, "gateway01", "gateway-other")
	e.insert(t, gateway, other)
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return e.usage.AddDevices(ctx, tenant, n+2, 10000)
	}))
	ctrl := gomock.NewController(t)
	products := mock.NewMockProductCatalog(ctrl)
	products.EXPECT().Product(gomock.Any(), tenant, gwProduct).Return(biz.Product{ID: gwProduct, NodeType: biz.NodeTypeGateway}, nil).AnyTimes()
	products.EXPECT().Product(gomock.Any(), tenant, memberProduct).Return(biz.Product{ID: memberProduct, NodeType: biz.NodeTypeSubDevice}, nil).AnyTimes()
	scope := mock.NewMockScopeResolver(ctrl)
	scope.EXPECT().Resolve(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, f authz.ScopeFilter) (authz.ScopeFilter, error) { return f, nil }).AnyTimes()
	clk := clock.NewFake(testNow)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: clk, IDs: idgen.V7{}})
	rec, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(clk))
	require.NoError(t, err)
	codec := aip.NewCodec("审计值")
	service.RegisterDeviceAudit(codec)
	env := &topologyEnv{deviceEnv: e, tenant: tenant, gateway: gateway, other: other, members: members, clock: clk}
	secrets := mock.NewMockDeviceSecrets(ctrl)
	secrets.EXPECT().Generate().Return("new-secret").AnyTimes()
	secrets.EXPECT().Seal(gomock.Any(), tenant, gomock.Any(), "new-secret").Return(biz.SealedSecret{Cipher: []byte("sealed"), KeyVersion: 1}, nil).AnyTimes()
	limiter := mock.NewMockRateLimiter(ctrl)
	limiter.EXPECT().AllowN(gomock.Any(), tenant, 1).Return(nil).AnyTimes()
	env.uc = biz.NewDeviceUsecase(biz.DeviceDeps{
		Secrets: secrets, SecretLimiter: limiter, Tx: e.tx, QueryTx: e.tx, Devices: e.repo, Queries: e.query, Topology: e.repo, SubDevices: e.query, Products: products, Usage: e.usage, Clock: clk,
		QueryLimiter: data.NewQueryLimiter(10, time.Second, nil), Scope: scope, GatewayLimit: func(context.Context, uuid.UUID) (int64, error) { return 1500, env.limitErr },
		Journal: data.NewScopeJournal(e.data, writer), Events: data.NewEventPublisher(e.data, writer, aip.NewCodec("事件载荷")),
		Auditor: data.NewAuditor(e.data, rec, codec), Metrics: (*data.DeviceMetrics)(nil),
	})
	pager, err := pagination.NewPager(strings.Repeat("k", 32), "")
	require.NoError(t, err)
	env.ctx = principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeUser, ID: idgen.NewString(), TenantID: tenant.String(), DataScope: principal.ScopeAll})
	env.svc = service.NewDeviceService(env.uc, nil, pager)
	return env
}

func (e *topologyEnv) change(attach bool, gateway *biz.Device, items ...*biz.Device) error {
	ids := make([]uuid.UUID, len(items))
	for i, d := range items {
		ids[i] = d.ID
	}
	_, err := e.uc.ChangeTopology(e.ctx, biz.TopologyChange{Tenant: e.tenant, Gateway: gateway.ID, Members: ids, Attach: attach})
	return err
}

// auditEntries 返回发件箱中的审计，键为操作与资源名，同一操作对同一资源只能有一条。
// 审计 ID 取自业务时刻，固定时钟下不反映写入顺序，不能按 ID 排序后取第几条。
func (e *topologyEnv) auditEntries(t *testing.T) map[string]*eventv1.AuditRecord {
	t.Helper()
	rows, err := e.admin.Query(e.ctx, "SELECT subject,payload FROM mq_outbox WHERE subject LIKE 'audit.%'")
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]*eventv1.AuditRecord{}
	for rows.Next() {
		var subject string
		var payload []byte
		require.NoError(t, rows.Scan(&subject, &payload))
		entry := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(payload, entry))
		key := strings.TrimPrefix(subject, "audit.device.device.") + " " + entry.GetResourceName()
		require.NotContains(t, out, key)
		out[key] = entry
	}
	require.NoError(t, rows.Err())
	return out
}

func TestTopologyPlatform(t *testing.T) {
	e := newTopology(t, 3)
	a, b, c := e.members[0], e.members[1], e.members[2]
	gw := service.DeviceName(e.gateway.ID)
	req := &devicev1.AttachSubDevicesRequest{Name: gw, SubDevices: []string{service.DeviceName(b.ID), service.DeviceName(a.ID)}}
	resp, err := e.svc.AttachSubDevices(e.ctx, req)
	require.NoError(t, err)
	require.Len(t, resp.GetSubDevices(), 2)
	assert.Equal(t, req.GetSubDevices()[0], resp.GetSubDevices()[0].GetName())
	assert.Equal(t, gw, resp.GetSubDevices()[1].GetGateway())
	assert.True(t, resp.GetSubDevices()[1].GetAttachTime().AsTime().Equal(testNow.Truncate(time.Microsecond)))
	e.clock.Advance(time.Second)
	again, err := e.svc.AttachSubDevices(e.ctx, req)
	require.NoError(t, err)
	assert.Equal(t, resp.GetSubDevices()[0].GetEtag(), again.GetSubDevices()[0].GetEtag())
	var watermark, changed time.Time
	require.NoError(t, e.admin.QueryRow(e.ctx, "SELECT topology_request_at,gateway_changed_at FROM device WHERE id=$1", a.ID).Scan(&watermark, &changed))
	assert.Equal(t, time.Second, watermark.Sub(changed))
	require.ErrorIs(t, e.change(true, e.other, c, b), biz.ErrDeviceAlreadyAttached)
	require.ErrorIs(t, e.change(true, a, c), biz.ErrDeviceNotGateway)
	require.ErrorIs(t, e.change(true, e.gateway, e.other), biz.ErrDeviceNotSubDevice)
	require.ErrorIs(t, e.change(true, e.gateway, c, c), errorx.InvalidField("x", "x"))
	var at *time.Time
	require.NoError(t, e.admin.QueryRow(e.ctx, "SELECT topology_request_at FROM device WHERE id=$1", c.ID).Scan(&at))
	assert.Nil(t, at)
	first, err := e.svc.ListSubDevices(e.ctx, &devicev1.ListSubDevicesRequest{Parent: gw, PageSize: 1})
	require.NoError(t, err)
	require.Len(t, first.GetSubDevices(), 1)
	assert.Equal(t, int32(2), first.GetTotalSize())
	assert.Equal(t, service.DeviceName(a.ID), first.GetSubDevices()[0].GetName())
	require.NotEmpty(t, first.GetNextPageToken())
	next := &devicev1.ListSubDevicesRequest{Parent: gw, PageSize: 1, PageToken: first.GetNextPageToken()}
	second, err := e.svc.ListSubDevices(e.ctx, next)
	require.NoError(t, err)
	require.Len(t, second.GetSubDevices(), 1)
	assert.Equal(t, service.DeviceName(b.ID), second.GetSubDevices()[0].GetName())
	assert.Empty(t, second.GetNextPageToken())
	next.Parent = service.DeviceName(e.other.ID)
	_, err = e.svc.ListSubDevices(e.ctx, next)
	require.Error(t, err)
	restricted := principal.WithPrincipal(e.ctx, &principal.Principal{Type: principal.TypeUser, ID: idgen.NewString(), TenantID: e.tenant.String(), DataScope: principal.ScopeOrg, OrgIDs: []string{a.OrgID.String()}})
	sensor, err := e.svc.GetDevice(restricted, &devicev1.GetDeviceRequest{Name: service.DeviceName(a.ID)})
	require.NoError(t, err)
	assert.Empty(t, sensor.GetGateway())
	_, err = e.svc.ListSubDevices(restricted, &devicev1.ListSubDevicesRequest{Parent: gw})
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	e.exec(t, "UPDATE device SET org_id=$1 WHERE id=$2", a.OrgID, e.gateway.ID)
	page, err := e.svc.ListSubDevices(restricted, &devicev1.ListSubDevicesRequest{Parent: gw})
	require.NoError(t, err)
	assert.Equal(t, int32(1), page.GetTotalSize())
	_, err = e.svc.AttachSubDevices(restricted, req)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	foreign := principal.WithPrincipal(e.ctx, &principal.Principal{Type: principal.TypeUser, ID: idgen.NewString(), TenantID: idgen.NewString(), DataScope: principal.ScopeAll})
	_, err = e.svc.AttachSubDevices(foreign, req)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	require.NoError(t, e.change(false, e.other, a))
	_, err = e.svc.DetachSubDevices(e.ctx, &devicev1.DetachSubDevicesRequest{Name: gw, SubDevices: req.GetSubDevices()})
	require.NoError(t, err)
	require.NoError(t, e.change(false, e.gateway, a))
	subjects := queryStrings(t, e.admin, "SELECT subject FROM mq_outbox ORDER BY subject")
	assert.Equal(t, []string{"audit.device.device.attached", "audit.device.device.detached", "dom.device.device.access_revoked", "dom.device.device.access_revoked", "dom.device.device.changed", "dom.device.device.changed", "dom.device.device.changed", "dom.device.device.changed"}, subjects)
}

// 只能看到子设备的用户修改或删除它时，返回值隐藏网关，审计仍记录真实归属。
func TestTopologyAudit(t *testing.T) {
	e := newTopology(t, 3)
	a, b := e.members[0], e.members[1]
	require.NoError(t, e.change(true, e.gateway, e.members...))
	gw := service.DeviceName(e.gateway.ID)
	restricted := principal.WithPrincipal(e.ctx, &principal.Principal{Type: principal.TypeUser, ID: idgen.NewString(), TenantID: e.tenant.String(), DataScope: principal.ScopeOrg, OrgIDs: []string{a.OrgID.String()}})
	enabled, err := e.uc.Enable(restricted, e.tenant, a.ID, 0)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, enabled.GatewayID)
	assert.NotNil(t, enabled.AttachTime)
	again, err := e.uc.Enable(restricted, e.tenant, a.ID, 0)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, again.GatewayID, "未改变内容的返回值同样隐藏网关")
	reset, err := e.uc.ResetSecret(restricted, e.tenant, a.ID, 0)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, reset.Device.GatewayID)
	require.NoError(t, e.uc.Delete(restricted, e.tenant, a.ID, 0))
	require.NoError(t, e.uc.Delete(e.ctx, e.tenant, e.gateway.ID, 0))

	entries, sub := e.auditEntries(t), service.DeviceName(a.ID)
	assert.ElementsMatch(t, []any{sub, service.DeviceName(b.ID), service.DeviceName(e.members[2].ID)},
		entries["attached "+gw].GetNewValue().AsMap()["sub_devices"])
	assert.Equal(t, gw, entries["enabled "+sub].GetOldValue().AsMap()["gateway"])
	assert.Equal(t, gw, entries["enabled "+sub].GetNewValue().AsMap()["gateway"])
	assert.Equal(t, gw, entries["deleted "+sub].GetOldValue().AsMap()["gateway"])
	assert.InDelta(t, 2, entries["deleted "+gw].GetOldValue().AsMap()["detached_count"], 0)
}

// 限额不可用时拒绝挂载，不改变归属。解除不依赖限额。
func TestTopologyLimitUnavailable(t *testing.T) {
	e := newTopology(t, 2)
	require.NoError(t, e.change(true, e.gateway, e.members[0]))
	e.limitErr = errors.New("iam 不可用")
	require.ErrorIs(t, e.change(true, e.gateway, e.members[1]), biz.ErrUnavailable)
	require.NoError(t, e.change(false, e.gateway, e.members[0]))
}

// 等待行锁期间设备移出调用者的数据范围，取得锁后按不存在处理。
func TestTopologyScopeAfterWaiting(t *testing.T) {
	e := newTopology(t, 2)
	member := e.members[0]
	e.exec(t, "UPDATE device SET org_id=$1 WHERE id=$2", member.OrgID, e.gateway.ID)
	blocker, err := adminConn(t, e.db).Begin(e.ctx)
	require.NoError(t, err)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer func() {
		if err := blocker.Rollback(e.ctx); !errors.Is(err, pgx.ErrTxClosed) {
			assert.NoError(t, err)
		}
	}()
	_, err = blocker.Exec(e.ctx, "UPDATE device SET org_id=$1 WHERE id=$2", idgen.New(), member.ID)
	require.NoError(t, err)
	e.ctx = principal.WithPrincipal(e.ctx, &principal.Principal{Type: principal.TypeUser, ID: idgen.NewString(), TenantID: e.tenant.String(), DataScope: principal.ScopeOrg, OrgIDs: []string{member.OrgID.String()}})
	var attachErr error
	wg.Go(func() { attachErr = e.change(true, e.gateway, member) })
	e.waitForLockWait(t, 1, "挂载未等到设备锁")
	require.NoError(t, blocker.Commit(e.ctx))
	wg.Wait()
	require.ErrorIs(t, attachErr, biz.ErrDeviceNotFound)
}

// 首次激活的批次一开始就取更新锁。先取共享锁再升级时，会与删除网关互相等待。
func TestConnectivityLockMode(t *testing.T) {
	e := newTopology(t, 2)
	repo := data.NewConnectivityRepo(e.data)
	ids := []uuid.UUID{e.members[0].ID, e.members[1].ID}
	first := map[uuid.UUID]time.Time{ids[0]: testNow, ids[1]: testNow}
	probe := func() error {
		var id uuid.UUID
		return e.admin.QueryRow(e.ctx, "SELECT id FROM device WHERE id=$1 FOR NO KEY UPDATE NOWAIT", ids[0]).Scan(&id)
	}
	lock := func(check func(error)) {
		require.NoError(t, e.tx.InTx(e.ctx, e.tenant, func(ctx context.Context) error {
			_, err := repo.LockDevices(ctx, e.tenant, ids, first)
			check(probe())
			return err
		}))
	}
	lock(func(err error) {
		var pg *pgconn.PgError
		require.ErrorAs(t, err, &pg)
		assert.Equal(t, "55P03", pg.Code, "需要写激活时间时直接持有更新锁")
	})
	e.exec(t, "UPDATE device SET activate_time=$1 WHERE id=ANY($2)", testNow, ids)
	lock(func(err error) { require.NoError(t, err, "无需写激活时间时只持共享锁") })
}

func TestTopologyInternal(t *testing.T) {
	e := newTopology(t, 2)
	a, b := e.members[0], e.members[1]
	require.NoError(t, e.change(true, e.gateway, a))
	repo := data.NewAuthContextRepo(e.data)
	ids := []uuid.UUID{a.ID, b.ID, idgen.New(), a.ID}
	svc := service.NewInternalService(nil, biz.NewInternalAuthUsecase(biz.InternalAuthDeps{Tx: e.tx, Topology: repo}), nil, nil, nil, service.RuleDeps{}, nil)
	as := func(name string) context.Context {
		return principal.WithPrincipal(e.ctx, &principal.Principal{ID: name, Type: principal.TypeService})
	}
	gwReq := &devicev1.BatchGetDeviceGatewaysRequest{TenantId: e.tenant.String()}
	for _, id := range ids {
		gwReq.DeviceIds = append(gwReq.DeviceIds, id.String())
	}
	gateways, err := svc.BatchGetDeviceGateways(as("alarm"), gwReq)
	require.NoError(t, err)
	require.Len(t, gateways.GetResults(), 4)
	assert.Equal(t, e.gateway.ID.String(), gateways.GetResults()[0].GetGatewayId())
	assert.Equal(t, e.gateway.ProductID.String(), gateways.GetResults()[3].GetGatewayProductId())
	assert.True(t, gateways.GetResults()[1].GetFound())
	assert.Empty(t, gateways.GetResults()[1].GetGatewayId())
	assert.False(t, gateways.GetResults()[2].GetFound())
	products := &devicev1.CheckAttachedProductsRequest{TenantId: e.tenant.String(), GatewayId: e.gateway.ID.String(), ProductKeys: []string{a.ProductKey, "missing1", a.ProductKey}}
	checked, err := svc.CheckAttachedProducts(as("connector"), products)
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false, true}, checked.GetAttached())
	resolve := &devicev1.BatchResolveSubDevicesRequest{TenantId: e.tenant.String(), GatewayId: e.gateway.ID.String()}
	for _, name := range []string{a.Name, b.Name, "missing", a.Name} {
		resolve.Devices = append(resolve.Devices, &devicev1.BatchResolveSubDevicesRequest_Key{ProductKey: a.ProductKey, DeviceName: name})
	}
	resolved, err := svc.BatchResolveSubDevices(as("processor"), resolve)
	require.NoError(t, err)
	require.Len(t, resolved.GetResults(), 4)
	assert.True(t, resolved.GetResults()[0].GetAttached())
	assert.False(t, resolved.GetResults()[0].GetEnabled())
	assert.Equal(t, a.ID.String(), resolved.GetResults()[3].GetDeviceId())
	assert.False(t, resolved.GetResults()[1].GetAttached())
	assert.False(t, resolved.GetResults()[2].GetFound())
	_, err = svc.CheckAttachedProducts(as("processor"), products)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	_, err = svc.BatchResolveSubDevices(as("connector"), resolve)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	_, err = svc.BatchGetDeviceGateways(as("connector"), gwReq)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	require.NoError(t, e.tx.InReadOnly(e.ctx, e.tenant, func(ctx context.Context) error {
		record, found, err := repo.GetAuthRecord(ctx, e.tenant, a.ProductID, a.Name)
		require.True(t, found)
		assert.Equal(t, e.gateway.ID, record.GatewayID)
		assert.Equal(t, int64(2), record.Revision)
		return err
	}))
	e.exec(t, "UPDATE device SET deleted_at=now() WHERE id=$1", e.gateway.ID)
	stale, err := svc.BatchGetDeviceGateways(as("alarm"), gwReq)
	require.NoError(t, err)
	assert.Empty(t, stale.GetResults()[0].GetGatewayId())
	require.NoError(t, e.change(true, e.other, a))
}

func TestTopologyCapacity(t *testing.T) {
	e := newTopology(t, 1501)
	e.exec(t, "UPDATE device SET gateway_id=$1,gateway_changed_at=now() WHERE product_id=$2 AND id<$3", e.gateway.ID, e.members[0].ProductID, e.members[1499].ID)
	var errs [2]error
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range errs {
		wg.Go(func() {
			<-start
			errs[i] = e.change(true, e.gateway, e.members[1499+i])
		})
	}
	close(start)
	wg.Wait()
	require.Equal(t, 1, len(slices.DeleteFunc(slices.Clone(errs[:]), func(err error) bool { return err == nil })))
	for _, err := range errs {
		if err != nil {
			require.ErrorIs(t, err, biz.ErrQuotaExceeded)
		}
	}
	var count int
	require.NoError(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM device WHERE gateway_id=$1", e.gateway.ID).Scan(&count))
	require.Equal(t, 1500, count)
	require.NoError(t, e.uc.Delete(e.ctx, e.tenant, e.gateway.ID, 1))
	require.NoError(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM device WHERE gateway_id=$1", e.gateway.ID).Scan(&count))
	require.Zero(t, count)
	require.NoError(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM mq_outbox WHERE subject='dom.device.device.access_revoked'").Scan(&count))
	require.Equal(t, 1, count)
}

func TestTopologyLateAttach(t *testing.T) {
	e := newTopology(t, 2)
	member := e.members[0]
	require.Less(t, member.ID.String(), e.gateway.ID.String())
	// 模拟挂载快于删除提交，却晚于删除最初读取的情况。
	blocker, err := adminConn(t, e.db).Begin(e.ctx)
	require.NoError(t, err)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer func() {
		if err := blocker.Rollback(e.ctx); !errors.Is(err, pgx.ErrTxClosed) {
			assert.NoError(t, err)
		}
	}()
	_, err = blocker.Exec(e.ctx, "SELECT id FROM device WHERE id=$1 FOR NO KEY UPDATE", e.gateway.ID)
	require.NoError(t, err)
	_, err = blocker.Exec(e.ctx, "UPDATE device SET gateway_id=$1,gateway_changed_at=now() WHERE id=$2", e.gateway.ID, member.ID)
	require.NoError(t, err)
	var deleteErr error
	wg.Go(func() { deleteErr = e.uc.Delete(e.ctx, e.tenant, e.gateway.ID, 0) })
	e.waitForLockWait(t, 1, "删除者未等到网关行锁")
	require.NoError(t, blocker.Commit(e.ctx))
	wg.Wait()
	require.NoError(t, deleteErr)
	var gateway *uuid.UUID
	require.NoError(t, e.admin.QueryRow(e.ctx, "SELECT gateway_id FROM device WHERE id=$1", member.ID).Scan(&gateway))
	assert.Nil(t, gateway)
}

func TestTopologyConcurrentLocks(t *testing.T) {
	e := newTopology(t, 30)
	require.NoError(t, e.change(true, e.gateway, e.members...))
	ids := make([]uuid.UUID, 0, len(e.members)+2)
	ids = append(ids, e.gateway.ID, e.other.ID)
	for _, member := range e.members {
		ids = append(ids, member.ID)
	}
	events := make([]biz.StatusEvent, 0, len(ids))
	for _, id := range ids {
		events = append(events, biz.StatusEvent{TenantID: e.tenant, DeviceID: id, State: biz.ConnOnline, Epoch: 1, EventTime: testNow})
	}
	status := biz.NewConnectivityUsecase(biz.ConnectivityDeps{Tx: e.tx, Repo: data.NewConnectivityRepo(e.data), Metrics: (*data.ConnectivityMetrics)(nil)})
	var wg sync.WaitGroup
	start := make(chan struct{})
	var errs [16]error
	for i := range errs {
		wg.Go(func() {
			<-start
			switch i % 4 {
			case 0:
				_, errs[i] = status.Apply(e.ctx, e.tenant, events)
			case 1:
				// 与影子批次相同的行锁，不提前引入影子表。
				errs[i] = e.tx.InTx(e.ctx, e.tenant, func(ctx context.Context) error {
					_, err := data.NewGroupRepo(e.data, nil).DeviceOwners(ctx, e.tenant, ids, true)
					return err
				})
			case 2:
				if i == 2 {
					errs[i] = e.uc.Delete(e.ctx, e.tenant, e.gateway.ID, 0)
					return
				}
				errs[i] = e.change(false, e.gateway, e.members...)
			case 3:
				if i == 3 {
					// 用与签名改挂相同的锁和写入方法，模拟旧网关删除期间的原子改挂。
					errs[i] = e.tx.InTx(e.ctx, e.tenant, func(ctx context.Context) error {
						if _, err := e.repo.TopologyDevices(ctx, e.tenant, ids[1:], true); err != nil {
							return err
						}
						change := biz.TopologyChange{Tenant: e.tenant, Gateway: e.other.ID, Members: ids[2:], Attach: true}
						return e.repo.WriteTopology(ctx, change, change.Members, testNow)
					})
					return
				}
				errs[i] = e.change(true, e.other, e.members...)
			}
		})
	}
	close(start)
	wg.Wait()
	require.NoError(t, errs[2])
	for i, err := range errs {
		if i%4 == 2 && errors.Is(err, biz.ErrDeviceNotFound) || i%4 == 3 && errors.Is(err, biz.ErrDeviceAlreadyAttached) {
			continue
		}
		require.NoError(t, err)
	}
	var deadlocks, orphans int
	require.NoError(t, e.admin.QueryRow(e.ctx, "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()").Scan(&deadlocks))
	require.Zero(t, deadlocks)
	require.NoError(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM device WHERE gateway_id=$1", e.gateway.ID).Scan(&orphans))
	require.Zero(t, orphans)
}

func TestTopologyProductDeletion(t *testing.T) {
	e := newTopology(t, 2)
	require.NoError(t, e.change(true, e.gateway, e.members...))
	require.NoError(t, e.tx.InTx(e.ctx, e.tenant, func(ctx context.Context) error {
		devices, err := e.repo.LockWindowDevices(ctx, e.tenant, e.gateway.ProductID, time.Time{}, 500)
		require.NoError(t, err)
		require.Len(t, devices, 1)
		require.Equal(t, e.gateway.ID, devices[0].ID)
		d, err := e.repo.SoftDeleteDevice(ctx, e.tenant, e.gateway.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(2), d.DetachedCount)
		return nil
	}))
	d, err := e.get(t, e.tenant, e.members[0].ID)
	require.NoError(t, err)
	assert.Equal(t, int64(3), d.Revision)
	assert.Empty(t, d.GatewayID)
}

// 等待子设备锁时，另一网关先提交挂载。锁外网关快照不得掩盖刚提交的归属。
func TestTopologyAttachAfterWaiting(t *testing.T) {
	e := newTopology(t, 2)
	member := e.members[0]
	blocker, err := adminConn(t, e.db).Begin(e.ctx)
	require.NoError(t, err)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer func() {
		if err := blocker.Rollback(e.ctx); !errors.Is(err, pgx.ErrTxClosed) {
			assert.NoError(t, err)
		}
	}()
	_, err = blocker.Exec(e.ctx, "UPDATE device SET gateway_id=$1,gateway_changed_at=now() WHERE id=$2", e.gateway.ID, member.ID)
	require.NoError(t, err)
	var attachErr error
	wg.Go(func() { attachErr = e.change(true, e.other, member) })
	e.waitForLockWait(t, 1, "后到的挂载未等到设备锁")
	require.NoError(t, blocker.Commit(e.ctx))
	wg.Wait()
	require.ErrorIs(t, attachErr, biz.ErrDeviceAlreadyAttached)
	d, err := e.get(t, e.tenant, member.ID)
	require.NoError(t, err)
	assert.Equal(t, e.gateway.ID, d.GatewayID)
}

// 以平台允许的最大批次核对事件和审计条数，并记录往返耗时。
func TestTopologyBatch(t *testing.T) {
	e := newTopology(t, 100)
	begin := time.Now()
	require.NoError(t, e.change(true, e.gateway, e.members...))
	mid := time.Now()
	require.NoError(t, e.change(false, e.gateway, e.members...))
	t.Logf("挂载 %s，解除 %s", mid.Sub(begin), time.Since(mid))
	var facts, revokes, audits int
	require.NoError(t, e.admin.QueryRow(e.ctx, `SELECT
count(*) FILTER (WHERE subject='dom.device.device.changed'),
count(*) FILTER (WHERE subject='dom.device.device.access_revoked'),
count(*) FILTER (WHERE subject LIKE 'audit.device.device.%') FROM mq_outbox`).Scan(&facts, &revokes, &audits))
	require.Equal(t, 200, facts)
	require.Equal(t, 100, revokes)
	require.Equal(t, 2, audits)
}
