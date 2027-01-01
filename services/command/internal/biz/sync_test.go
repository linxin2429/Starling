package biz

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestSyncWait(t *testing.T) {
	for _, tc := range []struct {
		name       string
		replyCode  int32
		sendSignal bool
		state      State
		want       error
	}{
		{"early", 200, true, Succeeded, nil},
		{"negative", -2, true, Failed, ErrReply},
		{"lost notification", 200, false, Succeeded, nil},
		{"late", 0, false, Timeout, ErrTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.input.Kind, f.input.Request = Fetch, Request{Method: "fetch", ID: idgen.New()}
			entered, release := make(chan Command, 1), make(chan struct{})
			unlock := sync.OnceFunc(func() { close(release) })
			defer unlock()
			f.pending = func(c Command) Outcome {
				entered <- c
				<-release
				return Outcome{Result: Written}
			}
			ctx, cancel := context.WithCancel(f.asUser(t))
			defer cancel()
			done := make(chan dispatched, 1)
			var group sync.WaitGroup
			group.Go(func() { c, err := f.UseCase.Send(ctx, f.input); done <- dispatched{command: c, err: err} })
			var c Command
			select {
			case c = <-entered:
			case res := <-done:
				t.Fatalf("过早返回 %v", res.err)
			case <-time.After(5 * time.Second):
				t.Fatal("未开始下发")
			}
			require.Eventually(t, func() bool { return f.clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
			require.True(t, c.ExpireTime().IsZero())
			require.Equal(t, int32(1), f.metrics.waiting.Load())
			require.Equal(t, TimerRPC, f.scheduled[0].Kind)
			event := Feedback{Device: c.device(), MessageID: c.MessageID(), Reply: &Reply{Code: tc.replyCode, At: f.clk.Now()}}
			signal := func(_ context.Context, id uuid.UUID) error {
				require.Equal(t, c.ID, id)
				if tc.sendSignal {
					f.notify <- struct{}{}
					return nil
				}
				return ErrUnavailable
			}
			if tc.replyCode != 0 {
				require.NoError(t, f.Receive(ctx, event, signal))
			}
			if !tc.sendSignal {
				f.clk.Advance(time.Second)
			}
			var res dispatched
			select {
			case res = <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("等待没有被应答或截止时间唤醒")
			}
			group.Wait()
			require.ErrorIs(t, res.err, tc.want)
			require.Equal(t, tc.state, res.command.State)
			require.True(t, res.command.SentAt.IsZero())
			if tc.replyCode == 0 {
				event.Reply.Code, event.Reply.At = 200, f.clk.Now()
				require.NoError(t, f.Receive(ctx, event, signal))
				require.Equal(t, Timeout, f.store.row.State)
			}
			// 尚有下行在途时占用名额，但同一 request_id 仍能直接读取结果。
			f.product.ModelVersion = 0
			got, err := f.send(t)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.state, got.State)
			unlock()
			f.Wait()
			require.Equal(t, tc.state, f.store.row.State)
			require.False(t, f.store.row.SentAt.IsZero())
			require.Equal(t, int32(0), f.metrics.waiting.Load())
			require.Len(t, f.sent, 1)
		})
	}
}

func TestSyncEarlyFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*fixture)
		sent  int
		want  error
	}{
		{"offline", func(f *fixture) { f.session = Session{} }, 0, ErrOffline},
		{"session", func(f *fixture) { f.sessionErr = ErrTimeout }, 0, ErrUnavailable},
		{"quota", func(f *fixture) { f.scheduleResult = TimerQuota }, 0, ErrUnavailable},
		{"schedule", func(f *fixture) { f.scheduleErr = context.Canceled }, 0, ErrUnavailable},
		{"subscription rejected", func(f *fixture) { f.subscribeErr = ErrDenied }, 0, ErrUnavailable},
		{"limited", func(f *fixture) { f.pending = func(Command) Outcome { return Outcome{Result: RateLimitedAck} } }, 1, ErrRate},
		{"no responders", func(f *fixture) {
			f.pending = func(Command) Outcome { return Outcome{Result: Transient, RetryOnce: true} }
		}, 2, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.input.Kind, f.input.Params, f.input.ServiceID = Invoke, []byte("{}"), "start"
			tc.setup(f)
			c, err := f.send(t)
			f.Wait()
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, Failed, c.State)
			require.True(t, c.UnconfirmedAt.IsZero())
			require.Len(t, f.sent, tc.sent)
			require.Zero(t, f.metrics.waiting.Load())
			require.Empty(t, f.queue.entries)
		})
	}
}

// 调用者提供的剩余时间与前置操作耗尽预算有不同的错误语义。
type deadlineContext struct {
	context.Context
	deadline time.Time
}

func (c deadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

type slowDevice struct{ f *fixture }

func (d slowDevice) Resolve(ctx context.Context, p *principal.Principal, k Key) (Device, error) {
	d.f.clk.Advance(time.Second)
	return d.f.Resolve(ctx, p, k)
}

func TestSyncBudget(t *testing.T) {
	f := newFixture(t)
	f.input.Kind = Fetch
	f.Devices = slowDevice{f}
	_, err := f.UseCase.Send(deadlineContext{f.asUser(t), f.clk.Now().Add(1500 * time.Millisecond)}, f.input)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	_, err = f.UseCase.Send(deadlineContext{f.asUser(t), f.clk.Now().Add(2500 * time.Millisecond)}, f.input)
	require.ErrorIs(t, err, ErrUnavailable)
	require.Empty(t, f.store.created)
	require.Empty(t, f.sent)
	release, err := f.syncLimit.acquire(f.product.TenantID)
	require.NoError(t, err)
	defer release()
	_, err = f.send(t)
	require.ErrorIs(t, err, ErrRate)
}

// 读取属性可以在同一次调用内再发一次，服务调用结果未知后只等待应答。
func TestDispatchFailureAfterTimeout(t *testing.T) {
	for _, tc := range []struct {
		kind    Kind
		service string
		sent    int
	}{{Fetch, "", 2}, {Invoke, "start", 1}} {
		t.Run(string(tc.kind), func(t *testing.T) {
			f := newFixture(t)
			f.input.Kind, f.input.ServiceID = tc.kind, tc.service
			if tc.kind == Invoke {
				f.input.Params = []byte("{}")
			}
			f.pending = func(Command) Outcome {
				if len(f.sent) == 1 {
					return Outcome{Result: Unknown, RetryOnce: true}
				}
				return Outcome{Result: RateLimitedAck}
			}
			ctx, cancel := context.WithCancel(f.asUser(t))
			defer cancel()
			done := make(chan dispatched, 1)
			var group sync.WaitGroup
			group.Go(func() { c, err := f.UseCase.Send(ctx, f.input); done <- dispatched{command: c, err: err} })
			require.Eventually(t, func() bool { return f.clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
			f.Wait()
			f.clk.Advance(time.Second)
			var res dispatched
			select {
			case res = <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("超时没有唤醒等待方")
			}
			group.Wait()
			require.ErrorIs(t, res.err, ErrTimeout)
			require.Equal(t, Timeout, res.command.State)
			require.True(t, res.command.DeliveryUnconfirmed())
			require.Len(t, f.sent, tc.sent)
		})
	}
}
