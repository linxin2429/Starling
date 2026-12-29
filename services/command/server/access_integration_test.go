//go:build integration

package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func accessBroadcast() *commandv1.CreateBroadcastRequest {
	return &commandv1.CreateBroadcastRequest{
		RequestId: idgen.NewString(),
		Broadcast: &commandv1.Broadcast{ProductKey: testProductKey, Path: "announce", Payload: []byte("online")},
	}
}

// 先用有权限的主体实际下发，确保产品、节点、会话和请求均有效，越权读取的目标也确实存在。
func (e *stack) accessTargets(t *testing.T) (string, string) {
	t.Helper()
	ctx := e.user(t)
	e.connect(t, 49)
	score := float64(clock.Real().Now().Add(time.Minute).UnixMilli())
	added, err := e.vk.ZAddNX(ctx, session.NodeIndexKey(), redis.Z{Score: score, Member: node}).Result()
	require.NoError(t, err)
	if added != 0 {
		t.Cleanup(func() {
			require.NoError(t, e.vk.ZRem(context.WithoutCancel(ctx), session.NodeIndexKey(), node).Err())
		})
	}
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck { return written() })
	c, err := e.commands.SendDeviceMessage(ctx, &commandv1.SendDeviceMessageRequest{
		Device: e.set().GetDevice(), Path: "ctrl/probe", Payload: []byte("ok"), Qos: new(int32(0)),
	})
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, c.GetState())
	// 与前一个广播用例共享每秒一次的产品额度，只对明确未下发的限流结果重试。
	req := accessBroadcast()
	var b *commandv1.Broadcast
	require.Eventually(t, func() bool {
		b, err = e.broadcasts.CreateBroadcast(ctx, req)
		return !errors.Is(err, biz.ErrRate)
	}, 4*time.Second, 25*time.Millisecond)
	require.NoError(t, err)
	require.Positive(t, b.GetRespondedNodeCount())
	return c.GetName(), b.GetName()
}

// SEC-56 每次拒绝都复核两端租户的记录数，同时观察全部节点，防止写错租户或发往其他节点。
func (e *stack) deniedCheck(t *testing.T, foreign string) func(*testing.T, error, error) {
	t.Helper()
	pool, err := db.Open(t.Context(), e.migrator)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	type counts struct{ Commands, Broadcasts int64 }
	snapshot := func(t *testing.T, tenant string) counts {
		t.Helper()
		var n counts
		require.NoError(t, pool.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
			return pool.Conn(ctx).Raw(`SELECT (SELECT count(*) FROM command WHERE tenant_id = ?),
				(SELECT count(*) FROM broadcast WHERE tenant_id = ?)`, tenant, tenant).Row().Scan(&n.Commands, &n.Broadcasts)
		}, db.ReadOnly()))
		return n
	}
	owner := snapshot(t, e.tenant.String())
	require.Positive(t, owner.Commands)
	require.Positive(t, owner.Broadcasts)
	other := snapshot(t, foreign)
	confirm := e.broker.SubscriptionBarrier()
	sub, err := e.broker.NATS().SubscribeSync(mq.DownSubject("*"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sub.Unsubscribe()) })
	require.NoError(t, confirm(t.Context()))
	return func(t *testing.T, got, want error) {
		t.Helper()
		require.ErrorIs(t, got, want)
		require.Equal(t, owner, snapshot(t, e.tenant.String()))
		require.Equal(t, other, snapshot(t, foreign))
		// 下行采用请求应答；RPC 已结束，再等订阅连接的 PONG，避免依赖静默时长。
		require.NoError(t, e.broker.Flush(t.Context()))
		pending, _, err := sub.Pending()
		require.NoError(t, err)
		require.Zero(t, pending)
		dropped, err := sub.Dropped()
		require.NoError(t, err)
		require.Zero(t, dropped)
	}
}

func (e *stack) authorization(t *testing.T) {
	name, broadcast := e.accessTargets(t)
	foreign := idgen.NewString()
	check := e.deniedCheck(t, foreign)
	for _, tc := range []struct {
		name, tenant, role string
		scope              principal.DataScope
		want               error
	}{
		{"broadcast_reader", e.tenant.String(), "reader", principal.ScopeAll, biz.ErrDenied},
		{"broadcast_org", e.tenant.String(), "writer", principal.ScopeOrg, biz.ErrDenied},
		{"broadcast_foreign", foreign, "writer", principal.ScopeAll, biz.ErrProductNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &principal.Principal{
				ID: idgen.NewString(), Type: principal.TypeUser, TenantID: tc.tenant,
				DataScope: tc.scope, Roles: []string{tc.role},
			}
			_, err := e.broadcasts.CreateBroadcast(e.identity(t, p), accessBroadcast())
			check(t, err, tc.want)
		})
	}
	ctx := e.user(t)
	rows, err := e.commands.ListCommands(ctx, &commandv1.ListCommandsRequest{PageSize: 100})
	require.NoError(t, err)
	reader := &principal.Principal{
		ID: idgen.NewString(), Type: principal.TypeUser, TenantID: e.tenant.String(),
		DataScope: principal.ScopeAll, Roles: []string{"reader"},
	}
	denied := e.identity(t, reader)
	_, err = e.commands.SetDeviceProperties(denied, e.set())
	check(t, err, biz.ErrDenied)
	_, err = e.commands.CancelCommand(denied, &commandv1.CancelCommandRequest{Name: name})
	check(t, err, biz.ErrDenied)
	_, err = e.commands.GetCommand(denied, &commandv1.GetCommandRequest{Name: "commands/" + idgen.NewString()})
	check(t, err, biz.ErrCommandNotFound)
	reader.Type = principal.TypeApp
	reader.Roles = []string{"writer"}
	reader.Scopes = []string{"command:property:set"}
	_, err = e.commands.InvokeDeviceService(e.identity(t, reader), &commandv1.InvokeDeviceServiceRequest{
		Device: e.set().GetDevice(), ServiceId: "reboot",
	})
	check(t, err, biz.ErrDenied)
	reader.Type = principal.TypeUser
	reader.Scopes = nil
	reader.DataScope = principal.ScopeOrg
	org := e.identity(t, reader)
	_, err = e.commands.SetDeviceProperties(org, e.set())
	check(t, err, biz.ErrDeviceNotFound)
	_, err = e.commands.ListCommands(org, &commandv1.ListCommandsRequest{})
	check(t, err, biz.ErrDenied)
	_, err = e.commands.GetCommand(org, &commandv1.GetCommandRequest{Name: name})
	check(t, err, biz.ErrCommandNotFound)
	_, err = e.commands.CancelCommand(org, &commandv1.CancelCommandRequest{Name: name})
	check(t, err, biz.ErrCommandNotFound)
	reader.DataScope = principal.ScopeAll
	reader.TenantID = foreign
	other := e.identity(t, reader)
	_, err = e.commands.SetDeviceProperties(other, e.set())
	check(t, err, biz.ErrDeviceNotFound)
	_, err = e.commands.GetCommand(other, &commandv1.GetCommandRequest{Name: name})
	check(t, err, biz.ErrCommandNotFound)
	_, err = e.commands.CancelCommand(other, &commandv1.CancelCommandRequest{Name: name})
	check(t, err, biz.ErrCommandNotFound)
	_, err = e.broadcasts.GetBroadcast(other, &commandv1.GetBroadcastRequest{Name: broadcast})
	check(t, err, biz.ErrBroadcastNotFound)
	_, err = e.circuits.GetCommandScriptCircuit(ctx, &commandv1.GetCommandScriptCircuitRequest{
		Name: "products/" + e.product.String() + "/commandScriptCircuit",
	})
	check(t, err, biz.ErrDenied)
	service := e.identity(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"})
	_, err = e.commands.SetDeviceProperties(service, e.set())
	check(t, err, biz.ErrDenied)
	latest, err := e.commands.ListCommands(ctx, &commandv1.ListCommandsRequest{PageSize: 100})
	require.NoError(t, err)
	require.Len(t, latest.GetCommands(), len(rows.GetCommands()))
}

func (e *stack) connectRaw(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	key := session.Key("raw12345678", "lamp")
	s := session.Session{
		TenantID: e.tenant, ProductID: e.rawProduct, DeviceID: e.rawDevice, Epoch: 50,
		Node: node, ConnectionID: "raw12345678.lamp#50", Revision: 2, ConnectTime: clock.Real().Now(), MQTTVersion: "5",
	}
	require.NoError(t, e.vk.HSet(ctx, key, session.Encode(s)).Err())
	t.Cleanup(func() { require.NoError(t, e.vk.Del(context.WithoutCancel(ctx), key).Err()) })
}

func (e *stack) scripts(t *testing.T) {
	ctx := e.user(t)
	e.connectRaw(t)
	down := make(chan *eventv1.DownlinkMessage, 4)
	e.serve(t, node, func(_ context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		down <- msg
		return written()
	})
	raw := func() (*commandv1.Command, error) {
		req := e.set()
		req.Device = "devices/" + e.rawDevice.String()
		return e.commands.SetDeviceProperties(ctx, req)
	}
	c, err := raw()
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_TYPE_RAW, c.GetType())
	require.Equal(t, commandv1.Command_STATE_SENT, c.GetState())
	require.Len(t, down, 1)
	msg := <-down
	require.Equal(t, eventv1.DownlinkKind_DOWNLINK_KIND_RAW, msg.GetKind())
	require.Equal(t, []byte("binary"), msg.GetPayload())
	admin := e.identity(t, &principal.Principal{
		ID: idgen.NewString(), Type: principal.TypeUser,
		TenantID: e.tenant.String(), HomeTenantID: idgen.NewString(), PlatformAdmin: true, DataScope: principal.ScopeAll,
	})
	name := "products/" + e.rawProduct.String() + "/commandScriptCircuit"
	_, err = e.circuits.OpenCommandScriptCircuit(admin, &commandv1.OpenCommandScriptCircuitRequest{Name: name, ScriptVersion: 2})
	require.ErrorIs(t, err, biz.ErrVersion)
	_, err = e.circuits.OpenCommandScriptCircuit(admin, &commandv1.OpenCommandScriptCircuitRequest{Name: name, ScriptVersion: 3})
	require.NoError(t, err)
	record, err := e.circuits.GetCommandScriptCircuit(admin, &commandv1.GetCommandScriptCircuitRequest{Name: name})
	require.NoError(t, err)
	require.Equal(t, commandv1.CommandScriptCircuit_ACTION_OPEN, record.GetAction())
	_, err = raw()
	require.ErrorIs(t, err, biz.ErrScript)
	require.Empty(t, down)
	_, err = e.circuits.ResetCommandScriptCircuit(admin, &commandv1.ResetCommandScriptCircuitRequest{Name: name, ScriptVersion: 3})
	require.NoError(t, err)
	_, err = raw()
	require.NoError(t, err)
	require.Len(t, down, 1)

	// 本地仍缓存版本 3，且没有收到失效广播。在管理入口直接核对 product 的当前版本与归属。
	t.Cleanup(func() { e.rawVersion.Store(3) })
	e.rawVersion.Store(4)
	_, err = e.circuits.OpenCommandScriptCircuit(admin, &commandv1.OpenCommandScriptCircuitRequest{Name: name, ScriptVersion: 3})
	require.ErrorIs(t, err, biz.ErrVersion)
	require.Equal(t, "4", errorx.From(err).Metadata()["current_version"])
	record, err = e.circuits.GetCommandScriptCircuit(admin, &commandv1.GetCommandScriptCircuitRequest{Name: name})
	require.NoError(t, err)
	require.Equal(t, commandv1.CommandScriptCircuit_ACTION_RESET, record.GetAction())
	e.rawVersion.Store(-1)
	_, err = e.circuits.ResetCommandScriptCircuit(admin, &commandv1.ResetCommandScriptCircuitRequest{Name: name, ScriptVersion: 3})
	require.ErrorIs(t, err, biz.ErrProductNotFound)
	_, err = e.circuits.GetCommandScriptCircuit(admin, &commandv1.GetCommandScriptCircuitRequest{Name: name})
	require.ErrorIs(t, err, biz.ErrProductNotFound)
}

func (e *stack) ackLost(t *testing.T) {
	ctx := e.user(t)
	e.connect(t, 51)
	var calls atomic.Int32
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	e.serve(t, node, func(ctx context.Context, _ *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		calls.Add(1)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return written()
	})
	start := clock.Real().Now()
	_, err := e.commands.FetchDeviceProperties(ctx, &commandv1.FetchDevicePropertiesRequest{
		Device: e.set().GetDevice(), Timeout: durationpb.New(time.Second),
	})
	require.ErrorIs(t, err, biz.ErrTimeout)
	require.Less(t, clock.Real().Since(start), 2*time.Second)
	require.Equal(t, int32(1), calls.Load())
	name := errorx.From(err).Metadata()["command"]
	require.NotEmpty(t, name)
	c := e.wait(t, name, commandv1.Command_STATE_TIMEOUT)
	require.Nil(t, c.GetSentTime())
	unblock()
	require.Eventually(t, func() bool {
		late, err := e.commands.GetCommand(ctx, &commandv1.GetCommandRequest{Name: name})
		return err == nil && late.GetSentTime() != nil && !late.GetDeliveryUnconfirmed() && late.GetAttempts() == 1 &&
			late.GetRevision() == c.GetRevision()+1 && late.GetState() == commandv1.Command_STATE_TIMEOUT
	}, 4*time.Second, 20*time.Millisecond)
}
