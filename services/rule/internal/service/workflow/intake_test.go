package workflow

import (
	"context"
	"errors"
	"log/slog"
	"testing"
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

func TestIntakeIndependentPauses(t *testing.T) {
	clk := clock.NewFake(now())
	full := true
	m := &Intake{Clock: clk, Logger: slog.New(slog.DiscardHandler), Capacity: func(context.Context) error {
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
	m.update(t.Context())
	for _, name := range []string{"rule-alarm", "rule-notify", "rule-timer"} {
		require.Zero(t, clients[name].changes)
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
