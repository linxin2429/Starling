//go:build integration

package server

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// 连接仍在注册表内，节点却没有订阅。同步失败后用原 request_id 重试，异步由 retry 恢复。
func (e *stack) noResponders(t *testing.T) {
	ctx := e.user(t)
	e.connect(t, 53)
	require.NoError(t, e.broker.Flush(ctx))
	async, err := e.commands.SendDeviceMessage(ctx, &commandv1.SendDeviceMessageRequest{
		Device: e.set().GetDevice(), Path: "ctrl/retry", Payload: []byte("retry"), Qos: new(int32(0)),
	})
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, async.GetState())
	require.False(t, async.GetDeliveryUnconfirmed())
	mid := strings.TrimPrefix(async.GetName(), "commands/")
	spec := e.scheduler.find(t, biz.TimerRetry, mid)
	req := &commandv1.FetchDevicePropertiesRequest{Device: e.set().GetDevice(), RequestId: idgen.NewString()}
	_, err = e.commands.FetchDeviceProperties(ctx, req)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	var calls atomic.Int32
	e.serve(t, node, func(ctx context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		calls.Add(1)
		if msg.GetMid() != mid {
			if err := e.answer(ctx, msg, 200); err != nil {
				t.Errorf("发布设备应答失败 %v", err)
			}
		}
		return written()
	})
	e.fired(t, spec)
	e.wait(t, async.GetName(), commandv1.Command_STATE_SUCCEEDED)
	result, err := e.commands.FetchDeviceProperties(ctx, req)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, result.GetState())
	require.Equal(t, int32(2), calls.Load())
}

// 在独立的测试分库中分别模拟业务 SQL 失败和 COMMIT 期间连接中断。
func (e *stack) transactionFault(t *testing.T, commit bool) func() {
	t.Helper()
	pool, err := db.Open(t.Context(), e.migrator)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	tx := pool.Gorm().WithContext(t.Context())
	if commit {
		require.NoError(t, tx.Exec(`CREATE FUNCTION fail_write() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NULL; END $$`).Error)
		require.NoError(t, tx.Exec(`CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON command_request
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_write()`).Error)
	} else {
		require.NoError(t, tx.Exec(`CREATE FUNCTION fail_write() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'test command write failure'; END $$`).Error)
		require.NoError(t, tx.Exec(`CREATE TRIGGER reject_sent BEFORE UPDATE ON command FOR EACH ROW
			WHEN (OLD.state='created' AND NEW.state='sent') EXECUTE FUNCTION fail_write()`).Error)
	}
	restore := sync.OnceFunc(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		require.NoError(t, pool.Gorm().WithContext(ctx).Exec("DROP FUNCTION fail_write() CASCADE").Error)
	})
	t.Cleanup(restore)
	return restore
}

// 写出后 PG 的 SENT 事务失败。保留 CREATED 和可能写出标记，重复请求不得触发第二次下发。
func (e *stack) resultRollback(t *testing.T) {
	ctx := e.user(t)
	e.connect(t, 54)
	restore := e.transactionFault(t, false)
	received := make(chan *eventv1.DownlinkMessage, 4)
	e.serve(t, node, func(_ context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		received <- msg
		return written()
	})
	req := e.set()
	c, err := e.commands.SetDeviceProperties(ctx, req)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_CREATED, c.GetState())
	require.True(t, c.GetDeliveryUnconfirmed())
	restore()
	_, err = e.commands.SetDeviceProperties(ctx, req)
	require.ErrorIs(t, err, biz.ErrConflict)
	require.Len(t, received, 1)
	require.NoError(t, e.answer(ctx, <-received, 200))
	done := e.wait(t, c.GetName(), commandv1.Command_STATE_SUCCEEDED)
	require.False(t, done.GetDeliveryUnconfirmed())
	replay, err := e.commands.SetDeviceProperties(ctx, req)
	require.NoError(t, err)
	require.Equal(t, c.GetName(), replay.GetName())
	require.Empty(t, received)
}

// 创建事务的语句都成功，COMMIT 期间连接中断。对调用方只提供可查询的 ID 和 TIMEOUT。
func (e *stack) commitFailure(t *testing.T) {
	ctx := e.user(t)
	e.connect(t, 55)
	restore := e.transactionFault(t, true)
	var calls atomic.Int32
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return written()
	})
	req := e.set()
	_, err := e.commands.SetDeviceProperties(ctx, req)
	require.ErrorIs(t, err, biz.ErrTimeout)
	name := errorx.From(err).Metadata()["command"]
	require.NotEmpty(t, name)
	restore()
	_, err = e.commands.GetCommand(ctx, &commandv1.GetCommandRequest{Name: name})
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	require.Zero(t, calls.Load())
	for range 2 {
		c, err := e.commands.SetDeviceProperties(ctx, req)
		require.NoError(t, err)
		require.NotEqual(t, name, c.GetName())
		require.Equal(t, commandv1.Command_STATE_SENT, c.GetState())
	}
	require.Equal(t, int32(1), calls.Load())
}

func (e *stack) broadcastResults(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result eventv1.DeliveryResult
		want   int32
	}{
		{"expired", eventv1.DeliveryResult_DELIVERY_RESULT_EXPIRED, 1},
		{"no responder", 0, 1},
		{"no recipients", eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := e.user(t)
			require.NoError(t, e.vk.FlushAll(ctx).Err())
			score := float64(clock.Real().Now().Add(time.Minute).UnixMilli())
			require.NoError(t, e.vk.ZAdd(ctx, session.NodeIndexKey(), redis.Z{Score: score, Member: node}, redis.Z{Score: score, Member: "node-b"}).Err())
			e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck { return written() })
			if tc.result != 0 {
				e.serve(t, "node-b", func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
					return &eventv1.DeliveryAck{Result: tc.result}
				})
			}
			b, err := e.broadcasts.CreateBroadcast(ctx, &commandv1.CreateBroadcastRequest{Broadcast: &commandv1.Broadcast{
				ProductKey: testProductKey, Path: "announce", Payload: []byte("event"),
			}})
			require.NoError(t, err)
			require.Equal(t, int32(2), b.GetNodeCount())
			require.Equal(t, tc.want, b.GetRespondedNodeCount())
			require.Zero(t, b.GetRecipientCount())
		})
	}
}

func (e *stack) valkeyPaused(t *testing.T) {
	ctx := e.user(t)
	e.connect(t, 56)
	var calls atomic.Int32
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return written()
	})
	// CLIENT PAUSE 保持套接字与服务进程可达，单靠 DialTimeout 无法通过。
	require.NoError(t, e.vk.Do(ctx, "CLIENT", "PAUSE", 4000, "ALL").Err())
	before := clock.Real().Now()
	c, err := e.commands.SendDeviceMessage(ctx, &commandv1.SendDeviceMessageRequest{
		Device: e.set().GetDevice(), Path: "ctrl/paused", Payload: []byte("paused"), Qos: new(int32(0)),
	})
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_CREATED, c.GetState())
	require.Zero(t, c.GetAttempts())
	require.False(t, c.GetDeliveryUnconfirmed())
	_, err = e.commands.FetchDeviceProperties(ctx, &commandv1.FetchDevicePropertiesRequest{Device: e.set().GetDevice()})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = e.broadcasts.CreateBroadcast(ctx, &commandv1.CreateBroadcastRequest{Broadcast: &commandv1.Broadcast{
		ProductKey: testProductKey, Path: "announce", Payload: []byte("test"),
	}})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Zero(t, calls.Load())
	require.Less(t, clock.Real().Since(before), 2*time.Second)
	require.NoError(t, e.vk.Do(ctx, "CLIENT", "UNPAUSE").Err())
	done := e.wait(t, c.GetName(), commandv1.Command_STATE_SUCCEEDED)
	require.Equal(t, int32(1), done.GetAttempts())
	require.Equal(t, int32(1), calls.Load())
}

// 两条异步调用占住租户的全部脚本名额。其他调用等待约一秒后退出，异步记录留待重投。
func (e *stack) scriptLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(e.user(t), 15*time.Second)
	defer cancel()
	e.connectRaw(t)
	gate := &scriptGate{entered: make(chan struct{}, 8), release: make(chan struct{})}
	e.script.gate.Store(gate)
	var group sync.WaitGroup
	release := sync.OnceFunc(func() {
		e.script.gate.Store(nil)
		close(gate.release)
	})
	defer func() { release(); group.Wait() }()
	var calls atomic.Int32
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return written()
	})
	type result struct {
		command *commandv1.Command
		err     error
	}
	device := "devices/" + e.rawDevice.String()
	invoke := func(out chan<- result) {
		c, err := e.commands.InvokeDeviceService(ctx, &commandv1.InvokeDeviceServiceRequest{
			Device: device, ServiceId: "reboot", RequestId: idgen.NewString(),
		})
		out <- result{command: c, err: err}
	}
	first, deferred := make(chan result, 2), make(chan result, 2)
	for range 2 {
		group.Go(func() { invoke(first) })
	}
	for range 2 {
		select {
		case <-gate.entered:
		case <-ctx.Done():
			t.Fatal("脚本调用未开始")
		}
	}
	for range 2 {
		group.Go(func() { invoke(deferred) })
	}
	_, err := e.commands.FetchDeviceProperties(ctx, &commandv1.FetchDevicePropertiesRequest{Device: device, RequestId: idgen.NewString()})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	names := make([]string, 0, 2)
	for range 2 {
		got := <-deferred
		require.NoError(t, got.err)
		require.Equal(t, commandv1.Command_STATE_CREATED, got.command.GetState())
		require.Zero(t, got.command.GetAttempts())
		require.False(t, got.command.GetDeliveryUnconfirmed())
		names = append(names, got.command.GetName())
	}
	require.Empty(t, gate.entered)
	require.Zero(t, calls.Load())
	release()
	group.Wait()
	for range 2 {
		got := <-first
		require.NoError(t, got.err)
		require.Equal(t, commandv1.Command_STATE_SENT, got.command.GetState())
	}
	for _, name := range names {
		latest := e.wait(t, name, commandv1.Command_STATE_SENT)
		require.Equal(t, int32(1), latest.GetAttempts())
	}
	require.Equal(t, int32(4), calls.Load())
}
