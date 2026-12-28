//go:build integration

package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/lro"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (ts *testScheduler) Install(_ context.Context, c wf.Cron) (time.Time, error) {
	if !c.Enabled {
		return time.Time{}, nil
	}
	if len(ts.events) == 0 {
		return time.Time{}, corrupt()
	}
	p := ts.events[0]
	ts.proof = wf.TimerProof{
		TenantID: c.TenantID, Kind: "cron", ID: c.ID, Generation: p.Sequence, CronRevision: c.Revision,
		FireID: p.ID, MID: p.ID, FireAt: p.FireAt, PayloadDigest: sha256.Sum256(c.Payload),
	}
	return p.FireAt, nil
}

func (ts *testScheduler) Occurrences(_ context.Context, c wf.Cron) (wf.CronPage, error) {
	n := int64(len(ts.events))
	return wf.CronPage{Events: ts.events[c.Sequence:], Through: n}, nil
}

type testAggregate struct {
	pending bool
	value   float64
	page    wf.Occurrence
}

func (ag *testAggregate) Read(_ context.Context, o wf.Occurrence) ([]wf.AggregateValue, error) {
	ag.page = o
	if ag.pending {
		return nil, errorx.Unavailable("DATA_INGEST_PENDING", "处理进度未就绪")
	}
	return []wf.AggregateValue{{
		DeviceID: o.Devices[0], Quality: "OK", SampleCount: 6, Value: re.Value{Type: re.Double, Double: ag.value},
		QueryTime: o.End,
	}}, nil
}

func (x *rig) startSchedule(t *testing.T, kind re.Source) *testScheduler {
	t.Helper()
	d := definition(notify("notify"))
	d.Trigger = re.Trigger{
		Kind: kind, Cron: re.CronSpec{Expression: "*/5 * * * *", TimeZone: "UTC", MisfirePolicy: "SKIP"},
	}
	if kind == re.Aggregate {
		d.Trigger.Aggregate = re.AggregateSpec{
			PropertyID: "temp", Function: "AVG", MinSamples: 1,
			Width: 10 * time.Minute,
		}
	}
	x.compile(t, d)
	period := 5 * time.Minute
	now := x.db.now().Truncate(period).Add(period)
	x.clk.Set(now)
	event := wf.CronEvent{ID: uid(), FireAt: now, Revision: 1, Sequence: 1}
	ts := &testScheduler{events: []wf.CronEvent{event}}
	x.engine.Scheduler = ts
	ctx := t.Context()
	require.NoError(t, x.engine.Schedule(ctx, x.cat.b, now.Add(-period), true))
	ok, err := x.engine.TickCron(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, x.engine.ObserveTimer(ctx, ts.proof))
	ok, err = x.engine.TickCron(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	return ts
}

func (x *rig) nextOccurrence(t *testing.T, want bool) {
	t.Helper()
	ok, err := x.engine.TickOccurrence(t.Context(), x.tenant)
	require.NoError(t, err)
	require.Equal(t, want, ok)
}

func cronFlow(t *testing.T, x *rig) {
	ts := x.startSchedule(t, re.Cron)
	x.nextOccurrence(t, true)
	x.nextOccurrence(t, false)
	ctx := t.Context()
	require.NoError(t, x.engine.ObserveTimer(ctx, ts.proof))
	x.clk.Advance(time.Second)
	a := x.claim(t, "RECEIPT")
	require.Equal(t, ts.proof.FireID, a.Dispatch.RootMID)
	require.Equal(t, "BINDING", a.Dispatch.ObjectType)
	require.NoError(t, x.engine.Receive(ctx, feedback(x, a, 1, wf.Succeeded)))
	require.NoError(t, x.engine.Deliver(ctx, a))
	now := x.db.now()
	require.NoError(t, x.engine.Schedule(ctx, x.cat.b, now, false))
	ok, err := x.engine.TickCron(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	ts.events = append(ts.events, wf.CronEvent{
		Revision: 2, Sequence: 2, Reason: "SKIPPED", GapStart: now.Add(time.Minute), GapEnd: now.Add(4 * time.Minute),
	})
	ok, err = x.engine.TickCron(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	x.nextOccurrence(t, false)
}

type stepTracker struct {
	lro.StepContext
	finished bool
	next     time.Time
	result   json.RawMessage
}

func (s *stepTracker) Advance(_, _ json.RawMessage, _ int) error { return nil }
func (s *stepTracker) AdvanceAt(_, _ json.RawMessage, _ int, at time.Time) error {
	s.next = at
	return nil
}

func (s *stepTracker) Succeed(result json.RawMessage) error {
	s.result = result
	s.finished = true
	return nil
}
func (s *stepTracker) Fail(err error) error { return err }

func runStep(t *testing.T, x *rig, taskID string) *stepTracker {
	t.Helper()
	ctx := t.Context()
	var task *lro.Task
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(inner context.Context, tx *gorm.DB) error {
		var err error
		task, err = x.db.Tasks.Get(inner, tx, uuid.MustParse(x.tenant), uuid.MustParse(taskID))
		return err
	}))
	step := RecomputeStep{Store: x.db, Engine: x.engine}
	prepared, err := step.Prepare(ctx, task)
	require.NoError(t, err)
	sc := &stepTracker{}
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(inner context.Context, tx *gorm.DB) error {
		if err := step.Apply(inner, tx, task, prepared, sc); err != nil {
			return err
		}
		if sc.finished {
			return x.db.RecomputeTerminal(inner, tx, task, lro.StateSucceeded)
		}
		return nil
	}))
	return sc
}

func aggregateFlow(t *testing.T, x *rig) {
	ctx := t.Context()
	x.device()
	ts := x.startSchedule(t, re.Aggregate)
	remote := &testAggregate{pending: true, value: 10.0}
	x.engine.Aggregates = remote
	x.nextOccurrence(t, true)
	x.nextOccurrence(t, false)
	first := remote.page
	x.clk.Advance(5 * time.Second)
	remote.pending = false
	x.nextOccurrence(t, true)
	require.Equal(t, first.RequestID, remote.page.RequestID)
	require.Equal(t, 10*time.Minute, first.End.Sub(first.Start))
	x.nextOccurrence(t, true)
	x.nextOccurrence(t, false)
	r := x.request()
	req := wf.RecomputeRequest{
		TenantID: x.tenant, RuleID: r.RuleID, BindingID: r.BindingID, OccurrenceID: ts.proof.FireID,
		RequestID: r.RequestID,
		ActorID:   r.ActorID, Reason: "原始数据更正", ExpectedRevision: 1, Grant: r.Grant,
	}
	task, err := x.engine.Recompute(ctx, req)
	require.NoError(t, err)
	// 业务请求完全相同，但每次强复核均签发新的授权证据 ID。
	req.Grant.ID = uid()
	replay, err := x.engine.Recompute(ctx, req)
	require.NoError(t, err)
	require.Equal(t, task, replay)
	changed := req
	changed.Reason = "变更请求理由"
	_, err = x.engine.Recompute(ctx, changed)
	require.Equal(t, "RULE_EVIDENCE_CONFLICT", errorx.ReasonOf(err))
	changed = req
	changed.ActorID = uid()
	changed.Grant.AuthorizerID = changed.ActorID
	_, err = x.engine.Recompute(ctx, changed)
	require.Equal(t, "RULE_EVIDENCE_CONFLICT", errorx.ReasonOf(err))
	x.cat.reject = denied()
	_, err = x.engine.Recompute(ctx, req)
	require.ErrorIs(t, err, x.cat.reject)
	x.cat.reject = nil
	remote.pending = true
	deferred := runStep(t, x, task)
	require.True(t, deferred.next.After(x.db.now()))
	x.clk.Set(deferred.next)
	remote.pending = false
	remote.value = 11
	read := runStep(t, x, task)
	require.False(t, read.finished)
	require.NotEqual(t, first.RequestID, remote.page.RequestID)
	require.True(t, remote.page.Correction)
	published := runStep(t, x, task)
	require.True(t, published.finished)
	require.Contains(t, string(published.result), `"difference_count":1`)
	diff, err := x.engine.ListDifferences(ctx, x.tenant, task, r.ActorID, "", 10)
	require.NoError(t, err)
	require.Len(t, diff, 1)
	require.Equal(t, int64(2), diff[0].Revision)
	req.Grant.ID = uid()
	replay, err = x.engine.Recompute(ctx, req)
	require.NoError(t, err)
	require.Equal(t, task, replay, "已提交的同一请求不能因结果修订递增而再次创建任务")
	_, err = x.engine.ListDifferences(ctx, x.tenant, task, uid(), "", 10)
	require.Error(t, err)
	runs, err := x.engine.ListExecutions(ctx, wf.Query{TenantID: x.tenant, All: true, Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs, 1)
}
