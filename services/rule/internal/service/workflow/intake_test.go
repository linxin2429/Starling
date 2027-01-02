package workflow

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type fakePull struct {
	paused  bool
	changes int
}

func (f *fakePull) Pause() { f.paused = true; f.changes++ }

func (f *fakePull) Resume() { f.paused = false; f.changes++ }

type sourceLog struct {
	inspected []string
	receipts  []wf.SourceReceipt
	problem   error
}

func (l *sourceLog) InspectSource(_ context.Context, stream, durable string) error {
	l.inspected = append(l.inspected, stream+"/"+durable)
	return l.problem
}

func (l *sourceLog) RecordSource(_ context.Context, _, _ string, records []wf.SourceReceipt) error {
	l.receipts = append(l.receipts, records...)
	return l.problem
}

// 首次核对成功之前全部不领取。之后只有新输入受归档容量影响。
func TestIntakeIndependentPauses(t *testing.T) {
	clk := clock.NewFake(now())
	full := true
	discard := slog.New(slog.DiscardHandler)
	journal := &sourceLog{problem: context.DeadlineExceeded}
	m := &Intake{Clock: clk, Journal: journal, Logger: discard, Capacity: func(context.Context) error {
		if full {
			return context.DeadlineExceeded
		}
		return nil
	}}
	require.NotEmpty(t, m.Name())
	ingress := &Ingress{Intake: m, Partitions: 2}
	clients := map[string]*fakePull{}
	specs := ingress.Specs()
	for i := range specs {
		c := &fakePull{}
		m.Bind(specs[i], c)
		clients[specs[i].Durable] = c
	}
	verified, err := m.inspect(t.Context())
	require.NoError(t, err)
	require.False(t, verified)
	m.update(t.Context())
	for name, c := range clients {
		require.True(t, c.paused, name)
	}
	journal.problem = nil
	verified, err = m.inspect(t.Context())
	require.NoError(t, err)
	require.True(t, verified)
	journal.problem = context.DeadlineExceeded
	m.inspect(t.Context())
	for _, name := range []string{"rule-alarm", "rule-notify", "rule-timer"} {
		require.False(t, clients[name].paused, "放行后，周期巡检失败不再停止领取")
	}
	eval, security := clients["rule-eval"], clients["rule-security"]
	require.True(t, eval.paused)
	require.True(t, security.paused)
	full = false
	m.update(t.Context())
	require.False(t, eval.paused)
	require.False(t, security.paused)
	g := m.gates["rule-eval"]
	g.begin()
	g.hold(clk.Now())
	clk.Advance(2 * time.Second)
	m.update(t.Context())
	require.True(t, eval.paused)
	require.False(t, security.paused)
	g.finish(clk)
	m.update(t.Context())
	require.True(t, eval.paused)
	clk.Advance(time.Second)
	full = true
	m.update(t.Context())
	require.True(t, eval.paused)
	full = false
	m.update(t.Context())
	require.False(t, eval.paused)
	require.Equal(t, 4, eval.changes)
}

// flaky 是可以并发读写的来源与拉取开关。
type flaky struct {
	sourceLog
	down, paused atomic.Bool
	checks       atomic.Int64
}

func (f *flaky) Pause()  { f.paused.Store(true) }
func (f *flaky) Resume() { f.paused.Store(false) }

func (f *flaky) InspectSource(context.Context, string, string) error {
	f.checks.Add(1)
	if f.down.Load() {
		return context.DeadlineExceeded
	}
	return nil
}

// 启动时的短暂故障不能让副本等到一分钟后的巡检才开始领取。
func TestIntakeRetriesFirstCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := &flaky{}
		source.down.Store(true)
		m := &Intake{
			Clock: clock.Real(), Journal: source, Logger: slog.New(slog.DiscardHandler),
			Capacity: func(context.Context) error { return nil },
		}
		m.Bind((&Ingress{Intake: m, Partitions: 1}).Specs()[0], source)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- m.Run(ctx) }()
		synctest.Wait()
		require.True(t, source.paused.Load())
		source.down.Store(false)
		time.Sleep(firstCheckRetry + time.Second)
		synctest.Wait()
		require.False(t, source.paused.Load())
		checks := source.checks.Load()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		require.Equal(t, checks, source.checks.Load(), "放行后恢复每分钟一次")
		cancel()
		require.NoError(t, <-done)
	})
}

// partial 是部分流已封存的来源。
type partial struct {
	sourceLog
	sealed map[string]bool
}

func (p *partial) InspectSource(_ context.Context, stream, _ string) error {
	if p.sealed[stream] {
		return errorx.Unavailable(errorx.ReasonUnavailable, "已封存").WithCause(wf.ErrSourceSealed)
	}
	return p.problem
}

// 一条流封存不能挡住同一持久组的其他流。全部封存时可能连到了另一套 NATS，不领取。
func TestIntakeSealedStream(t *testing.T) {
	source := &partial{sealed: map[string]bool{"EVENTS_0": true, "EVENTS_1": true}}
	m := &Intake{
		Clock: clock.NewFake(now()), Journal: source, Logger: slog.New(slog.DiscardHandler),
		Capacity: func(context.Context) error { return nil },
	}
	spec, pull := (&Ingress{Intake: m, Partitions: 2}).Specs()[0], &fakePull{}
	m.Bind(spec, pull)
	m.update(t.Context())
	check := func(want bool) {
		t.Helper()
		admitted, err := m.inspect(t.Context())
		require.NoError(t, err)
		require.Equal(t, want, admitted)
		require.Equal(t, want, !pull.paused)
	}
	check(false)
	source.sealed["EVENTS_1"], source.problem = false, context.DeadlineExceeded
	check(false)
	source.problem = nil
	check(true)
}

// 缺少消费者时，只有封存的流不挡住其他流的创建。全部封存或流与启动时不同，可能连到了另一套 NATS，不能在那里创建。
func TestIntakeConsumerCreation(t *testing.T) {
	source := &partial{sealed: map[string]bool{"EVENTS_0": true}}
	m := &Intake{Clock: clock.NewFake(now()), Journal: source, Logger: slog.New(slog.DiscardHandler)}
	spec := (&Ingress{Intake: m, Partitions: 2}).Specs()[0]
	m.Bind(spec, &fakePull{})
	require.NoError(t, spec.OnGap(t.Context()))
	for _, problem := range []error{context.DeadlineExceeded, wf.ErrSourceRenewed} {
		source.problem = problem
		require.ErrorIs(t, spec.OnGap(t.Context()), problem)
	}
	source.problem, source.sealed["EVENTS_1"] = nil, true
	require.ErrorIs(t, spec.OnGap(t.Context()), wf.ErrSourceSealed)
}

// moved 在看到流不同之后用完核对的时限。
type moved struct {
	sourceLog
	cancel context.CancelFunc
}

func (m *moved) InspectSource(context.Context, string, string) error {
	m.cancel()
	return wf.ErrSourceRenewed
}

// 其余来源没有在时限内核对完，也不能漏掉退出。
func TestIntakeRenewedBeforeTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	source, pull := &moved{cancel: cancel}, &fakePull{}
	m := &Intake{Clock: clock.NewFake(now()), Journal: source, Logger: slog.New(slog.DiscardHandler)}
	spec := (&Ingress{Intake: m, Partitions: 2}).Specs()[0]
	m.Bind(spec, pull)
	admitted, err := m.audit(ctx, spec.Durable, spec.Streams)
	require.False(t, admitted)
	require.ErrorIs(t, err, wf.ErrSourceRenewed)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, pull.paused)
}

// 流与启动时不同时停止领取并退出，不能只记录日志。退出之前核对完全部来源，连到另一套 NATS 时它们都要封存。
func TestIntakeStopsWhenRenewed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		journal, pull := &sourceLog{problem: wf.ErrSourceRenewed}, &fakePull{}
		m := &Intake{
			Clock: clock.Real(), Journal: journal, Logger: slog.New(slog.DiscardHandler),
			Capacity: func(context.Context) error { return nil },
		}
		m.Bind((&Ingress{Intake: m, Partitions: 2}).Specs()[0], pull)
		m.update(t.Context())
		m.gates["rule-eval"].admit(true)
		require.False(t, pull.paused)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		require.ErrorIs(t, m.Run(ctx), wf.ErrSourceRenewed)
		require.Equal(t, []string{"EVENTS_0/rule-eval", "EVENTS_1/rule-eval"}, journal.inspected)
		require.True(t, pull.paused)
	})
}

func TestIntakeDependencyAndBacklog(t *testing.T) {
	for _, err := range []error{
		context.DeadlineExceeded, context.Canceled, errors.New("临时错误"),
		errorx.FailedPrecondition("RULE_SCOPE_INCOMPLETE", "等待检索授权证明").WithCause(ruleengine.ErrInvalid),
		errorx.Unavailable(errorx.ReasonUnavailable, "服务不可用"), errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "暂停新输入"),
	} {
		require.True(t, dependency(classified(err)))
	}
	for _, err := range []error{
		invalid(), ruleengine.ErrInvalid, ruleengine.ErrBudget,
		errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "超额").WithCause(ruleengine.ErrBudget),
		errorx.Aborted("RULE_EVIDENCE_CONFLICT", "无效证据"),
	} {
		require.True(t, mq.IsPermanent(classified(err)))
		require.False(t, dependency(classified(err)))
	}
	for _, err := range []error{
		nil, wf.ErrSourceBacklog, mq.ErrSkip, errorx.Aborted(errorx.ReasonConflict, "冲突"),
		errorx.FailedPrecondition("RULE_MANAGED", "托管规则"),
	} {
		require.False(t, dependency(classified(err)))
	}
	c := &fakePull{}
	g := &pullGate{consumer: c}
	for i, delay := range []time.Duration{250 * time.Millisecond, time.Second, 4 * time.Second, 16 * time.Second} {
		err := g.waitForPrefix(now(), wf.ErrSourceBacklog, uint64(i+1))
		got, ok := mq.RetryDelay(err)
		require.True(t, ok)
		require.Equal(t, delay, got)
		require.False(t, c.paused)
	}
	err := g.waitForPrefix(now(), wf.ErrSourceBacklog, deliveryBudget)
	require.ErrorIs(t, err, wf.ErrSourceBacklog)
	require.True(t, c.paused)
	require.False(t, mq.IsPermanent(err))
}

func TestIntakeChecksAndReceipts(t *testing.T) {
	clk := clock.NewFake(now())
	journal := &sourceLog{}
	m := &Intake{Clock: clk, Journal: journal, Logger: slog.New(slog.DiscardHandler)}
	ingress := &Ingress{Intake: m, Engine: &capture{}, Partitions: 8}
	c := &fakePull{}
	spec := ingress.Specs()[0]
	m.Bind(spec, c)
	gate := m.gates[spec.Durable]
	gate.refresh(clk.Now(), false)
	ctx := t.Context()
	require.NoError(t, spec.OnGap(ctx))
	require.Len(t, journal.inspected, 8)
	spec.OnDeadLetter(ctx, mq.DLQReasonPermanent)
	spec.OnDeadLetter(ctx, mq.DLQReasonPermanent)
	require.Len(t, m.alerts, 1)
	require.Len(t, journal.inspected, 8)
	journal.problem = context.DeadlineExceeded
	m.inspect(ctx)
	require.Len(t, journal.inspected, 16)
	require.ErrorIs(t, spec.OnGap(ctx), journal.problem)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, spec.OnGap(canceled), context.Canceled)
	require.Empty(t, spec.BatchHandler(ctx, nil))
	message := delivery(t, "processor", propertyEvent(), false)
	bad := delivery(t, "device", propertyEvent(), false)
	failed := spec.BatchHandler(ctx, []*mq.Delivery{message, bad})
	require.True(t, c.paused)
	for _, err := range failed {
		require.ErrorIs(t, err, journal.problem)
	}
	clk.Advance(time.Second)
	gate.refresh(clk.Now(), false)
	journal.problem = nil
	journal.receipts = nil
	good := spec.BatchHandler(ctx, []*mq.Delivery{message, bad})
	require.NoError(t, good[0])
	require.True(t, mq.IsPermanent(good[1]))
	require.Len(t, journal.receipts, 2)
	require.True(t, journal.receipts[1].Lost)
	require.False(t, c.paused)
}
