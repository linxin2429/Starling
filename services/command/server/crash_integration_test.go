//go:build integration

package server

import (
	"context"
	"io"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/conf"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

type crashExpectation struct {
	req *commandv1.SetDevicePropertiesRequest
	row crashRow
	end biz.State
}

type crashRig struct {
	*stack
	cfg      *conf.Config
	db       *db.DB
	down     chan *eventv1.DownlinkMessage
	retry    *commandv1.SetDevicePropertiesRequest
	expected map[string]*crashExpectation
}

// TestCommandCrashRecovery 在同一批隔离依赖上连续重启真实 command 进程。
// 每轮只运行一个副本，避免其他副本掩盖中断。父进程保留数据库、消息总线、设备与上游替身。
func TestCommandCrashRecovery(t *testing.T) {
	if token := os.Getenv(crashChildEnv); token != "" {
		runCrashChild(t, token)
		return
	}
	r := newCrashRig(t)
	for _, tc := range []struct {
		name string
		step func(*testing.T, *crashProcess)
	}{
		{"beforeCommit", r.beforeCommit},
		{"afterCommit", r.afterCommit},
		{"resend", r.resendWritten},
		{"dispatch", r.dispatchWritten},
		{"enqueue", r.afterEnqueue},
		{"recover", r.recoverAll},
	} {
		if !t.Run(tc.name, func(t *testing.T) { tc.step(t, r.start(t)) }) {
			return // 后续步骤以本次中断已发生为前提。
		}
	}
}

func newCrashRig(t *testing.T) *crashRig {
	t.Helper()
	e := &stack{inventory: newInventory(), scheduler: &schedulerStub{}}
	cfg := e.config(t)
	// 还原生产扫描间隔和宽限。除上线补发以外，调度替身只接收登记，不触发到期回调。
	cfg.Finalize = conf.DefaultConfig().Finalize
	require.NoError(t, cfg.Validate())
	ctx := t.Context()
	require.NoError(t, RunMigrate(ctx, cfg, []string{db.MigrateUp}, io.Discard))
	pool, err := db.Open(ctx, e.migrator)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	e.broker, err = mq.Connect(ctx, cfg.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.broker.Close(context.WithoutCancel(ctx))) })
	e.pub = mq.NewPublisher(e.broker, mq.PublisherOptions{Service: "processor"})
	js := e.broker.JetStream()
	require.NoError(t, mq.EnsureStreams(ctx, js, requiredStreams(cfg.Partitions())...))
	_, err = leader.EnsureBucket(ctx, js, cfg.Leader)
	require.NoError(t, err)
	r := &crashRig{
		stack: e, cfg: cfg, db: pool, down: make(chan *eventv1.DownlinkMessage, 16),
		expected: make(map[string]*crashExpectation),
	}
	r.installBarriers(t)
	e.serve(t, node, func(ctx context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		select {
		case r.down <- msg:
		case <-ctx.Done():
		}
		return written()
	})
	return r
}

func (r *crashRig) request(ttl time.Duration) *commandv1.SetDevicePropertiesRequest {
	req := r.set()
	req.Ttl = durationpb.New(ttl)
	return req
}

func (r *crashRig) track(t *testing.T, req *commandv1.SetDevicePropertiesRequest, state, end biz.State) crashRow {
	t.Helper()
	row := r.snapshot(t)[req.GetRequestId()]
	require.NotEmpty(t, row.ID)
	require.Equal(t, state, row.State)
	require.True(t, row.FinishedAt.IsZero())
	require.Equal(t, req.GetTtl().AsDuration(), row.Deadline.Sub(row.CreatedAt))
	require.NotContains(t, r.expected, row.RequestID)
	r.expected[row.RequestID] = &crashExpectation{req: req, row: row, end: end}
	return row
}

func (r *crashRig) takeDownlink(t *testing.T, row crashRow) *eventv1.DownlinkMessage {
	t.Helper()
	select {
	case msg := <-r.down:
		require.Equal(t, row.ID, msg.GetMid())
		return msg
	default:
		t.Fatalf("缺少 %s 的写出记录", row.ID)
		return nil
	}
}

func (r *crashRig) beforeCommit(t *testing.T, p *crashProcess) {
	r.connectRaw(t)
	r.retry = r.request(10 * time.Second)
	r.retry.Device = "devices/" + r.rawDevice.String()
	r.interruptRequest(t, p, r.retry, crashBeforeCommit)
	require.Empty(t, r.snapshot(t), "创建事务、幂等键必须同时回滚")
	require.Empty(t, r.down)
}

func (r *crashRig) afterCommit(t *testing.T, p *crashProcess) {
	// 原请求未提交。使用相同幂等键重试应成功受理，随后真实的退出不得丢失这条离线指令。
	accepted, err := r.commands.SetDeviceProperties(r.user(t), r.retry)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, accepted.GetState())
	first := r.track(t, r.retry, biz.Queued, biz.Expired)
	require.Equal(t, "commands/"+first.ID, accepted.GetName())

	r.connectRaw(t)
	req := r.request(10 * time.Second)
	req.Device = r.retry.GetDevice()
	r.interruptRequest(t, p, req, crashBeforeEncode)
	row := r.track(t, req, biz.Created, biz.Expired)
	require.True(t, row.Leased && row.Unconfirmed)
	require.Empty(t, r.down)
}

func (r *crashRig) resendWritten(t *testing.T, p *crashProcess) {
	req := r.request(time.Minute)
	accepted, err := r.commands.SetDeviceProperties(r.user(t), req)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, accepted.GetState())
	const epoch = 71
	r.connect(t, epoch)
	require.NoError(t, r.event(t.Context(), mq.EventTypeStatus, mq.CETypeStatusChanged, &eventv1.DeviceEvent{
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
		Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
			Epoch: epoch, State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE,
		}},
	}))
	spec := r.scheduler.findVersion(t, biz.TimerResend, r.device.String(), epoch)
	delay := clock.Real().Until(spec.GetFireTime().AsTime())
	require.LessOrEqual(t, delay, r.cfg.Resend.Delay+time.Second)
	timer := clock.Real().NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C():
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	r.killDuringWrite(t, p, crashResent, func() { r.fired(t, spec) })
	row := r.track(t, req, biz.Queued, biz.Succeeded)
	require.Equal(t, "commands/"+row.ID, accepted.GetName())
	require.True(t, row.Leased && row.Unconfirmed)
	r.checkQueued(t, row)
	// 在没有任何 command 进程时发送应答，要求后继进程从持久消费者恢复。
	require.NoError(t, r.answer(t.Context(), r.takeDownlink(t, row), 200))
}

func (r *crashRig) dispatchWritten(t *testing.T, p *crashProcess) {
	r.connect(t, 72)
	// 先留一条接口返回 SENT、设备不应答的指令，单独验证它能由终结扫描过期。
	sent := r.request(10 * time.Second)
	accepted, err := r.commands.SetDeviceProperties(r.user(t), sent)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_SENT, accepted.GetState())
	first := r.track(t, sent, biz.Sent, biz.Expired)
	require.Equal(t, "commands/"+first.ID, accepted.GetName())
	r.takeDownlink(t, first)

	req := r.request(time.Minute)
	r.interruptRequest(t, p, req, crashWritten)
	row := r.track(t, req, biz.Created, biz.Succeeded)
	require.True(t, row.Leased && row.Unconfirmed)
	require.NoError(t, r.answer(t.Context(), r.takeDownlink(t, row), 200))
}

func (r *crashRig) afterEnqueue(t *testing.T, p *crashProcess) {
	req := r.request(time.Minute)
	r.interruptRequest(t, p, req, crashEnqueued)
	row := r.track(t, req, biz.Created, biz.Expired)
	require.True(t, row.Leased)
	require.False(t, row.Unconfirmed)
	r.checkQueued(t, row)
	require.Empty(t, r.down)
}

func (r *crashRig) recoverAll(t *testing.T, p *crashProcess) {
	require.Len(t, r.expected, 6)
	tick := clock.Real().NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	var requeued bool
	for {
		rows := r.snapshot(t)
		require.Len(t, rows, len(r.expected))
		pending := false
		for id, want := range r.expected {
			row := rows[id]
			require.Equal(t, want.row.ID, row.ID)
			require.True(t, want.row.Deadline.Equal(row.Deadline), "恢复不得延长 %s 的有效期", row.ID)
			limit := want.row.Deadline.Add(90 * time.Second)
			if !row.State.Final() {
				require.True(t, clock.Real().Now().Before(limit), "超过截止时间 90 秒仍未终结 %+v", row)
				pending = true
				if !requeued && want.row.State == biz.Created && !want.row.Unconfirmed && row.State == biz.Queued {
					r.checkQueued(t, row)
					requeued = true
				}
				continue
			}
			require.Equal(t, want.end, row.State, "指令 %s", row.ID)
			require.Greater(t, row.Revision, want.row.Revision)
			require.False(t, row.Leased)
			require.False(t, row.FinishedAt.IsZero() || row.FinishedAt.After(limit), "终结时间越界 %+v", row)
			if want.end == biz.Expired {
				require.False(t, row.FinishedAt.Before(row.Deadline), "提前过期 %+v", row)
			}
		}
		if !pending {
			r.verifyReplay(t, rows)
			break
		}
		select {
		case <-tick.C():
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
	require.True(t, requeued, "入队中断后没有恢复到 QUEUED")
	for _, key := range []string{r.queueKey(r.device), r.queueKey(r.rawDevice)} {
		require.Eventually(t, func() bool {
			n, err := r.vk.ZCard(t.Context(), key).Result()
			return err == nil && n == 0
		}, 3*time.Second, 20*time.Millisecond, "终态指令未从离线队列清理")
	}
	require.Empty(t, r.down)
	p.stop(t, syscall.SIGTERM)
}

func (r *crashRig) verifyReplay(t *testing.T, rows map[string]crashRow) {
	t.Helper()
	for id, want := range r.expected {
		row := rows[id]
		replay, err := r.commands.SetDeviceProperties(r.user(t), want.req)
		require.NoError(t, err)
		require.Equal(t, "commands/"+row.ID, replay.GetName())
		require.Equal(t, row.Revision, replay.GetRevision())
		require.True(t, row.FinishedAt.Equal(replay.GetFinishTime().AsTime()))
		if want.end == biz.Succeeded {
			require.Equal(t, commandv1.Command_STATE_SUCCEEDED, replay.GetState())
			require.EqualValues(t, 200, replay.GetReplyCode())
		} else {
			require.Equal(t, commandv1.Command_STATE_EXPIRED, replay.GetState())
		}
		t.Logf("%s 从 %s 恢复到 %s，完成时间距原截止时间 %s", row.ID, want.row.State, row.State, row.FinishedAt.Sub(row.Deadline))
	}
	require.Equal(t, rows, r.snapshot(t))
}
