package biz_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

// 模拟事务已经执行相应 SQL 后收到异常。测试显式复用原始请求以验证写入与幂等记录一起回滚。
type interrupted struct {
	biz.Store
	stop string
}

func (s interrupted) after(stage string, err error) error {
	if err == nil && s.stop == stage {
		return biz.ErrUnavailable
	}
	return err
}

func (s interrupted) SaveKey(ctx context.Context, key biz.KeyState) error {
	return s.after("key", s.Store.SaveKey(ctx, key))
}

func (s interrupted) LockCursor(ctx context.Context, key string, rev int64) (biz.Cursor, error) {
	c, err := s.Store.LockCursor(ctx, key, rev)
	return c, s.after("lock cursor", err)
}

func (s interrupted) SaveCursor(ctx context.Context, c biz.Cursor) error {
	return s.after("cursor", s.Store.SaveCursor(ctx, c))
}

func (s interrupted) SaveSignal(ctx context.Context, v biz.StoredSignal, newRow bool) error {
	return s.after("signal", s.Store.SaveSignal(ctx, v, newRow))
}

func (s interrupted) SaveIncident(ctx context.Context, v biz.Incident, change string) error {
	return s.after("incident", s.Store.SaveIncident(ctx, v, change))
}

func (s interrupted) SaveTimer(ctx context.Context, v biz.Timer, newRow bool) error {
	return s.after("timer", s.Store.SaveTimer(ctx, v, newRow))
}

func (s interrupted) SaveCandidate(ctx context.Context, v biz.Candidate, newRow bool) error {
	return s.after("candidate", s.Store.SaveCandidate(ctx, v, newRow))
}

func (s interrupted) AddRecord(ctx context.Context, v biz.Record) error {
	return s.after("record", s.Store.AddRecord(ctx, v))
}

func (s interrupted) PublishChange(ctx context.Context, v biz.Change) error {
	return s.after("change", s.Store.PublishChange(ctx, v))
}

func (s interrupted) FinishRequest(ctx context.Context, c biz.Command, body []byte) error {
	return s.after("request", s.Store.FinishRequest(ctx, c, body))
}

func (s interrupted) RecordAudit(ctx context.Context, a biz.Audit) error {
	return s.after("audit", s.Store.RecordAudit(ctx, a))
}

func (s interrupted) Enqueue(ctx context.Context, kind, id string, v int64, at time.Time) error {
	return s.after("queue", s.Store.Enqueue(ctx, kind, id, v, at))
}

func (s interrupted) Participants(ctx context.Context, kind, id string) ([]biz.Participant, error) {
	p, err := s.Store.Participants(ctx, kind, id)
	return p, s.after("members", err)
}

func (s interrupted) LockMembers(ctx context.Context, ids []string) ([]biz.Participant, error) {
	p, err := s.Store.LockMembers(ctx, ids)
	return p, s.after("lock members", err)
}

func (s interrupted) Issue(ctx context.Context, n biz.Notification, group []biz.Candidate) error {
	return s.after("issue", s.Store.Issue(ctx, n, group))
}

func (s interrupted) SaveRelease(ctx context.Context, r biz.Release, actor string, newRow bool) error {
	return s.after("release", s.Store.SaveRelease(ctx, r, actor, newRow))
}

func (s interrupted) SaveResource(ctx context.Context, r biz.Resource, actor string, newRow bool) error {
	return s.after("resource", s.Store.SaveResource(ctx, r, actor, newRow))
}

func (s interrupted) AwakenSignals(ctx context.Context, id string, at time.Time) error {
	return s.after("awake", s.Store.AwakenSignals(ctx, id, at))
}

func TestRollbackRaise(t *testing.T) {
	for _, stage := range []string{
		"key", "lock cursor", "cursor", "signal", "incident", "timer", "candidate",
		"record", "change", "request", "audit", "queue",
	} {
		t.Run(stage, func(t *testing.T) {
			f := testutil.New()
			d := f.Definition()
			d.Escalations = []biz.Escalation{{Offset: time.Minute, Route: biz.Route{ID: idgen.NewString(), Revision: 1}}}
			r := f.Publish(t, f.Create(t, biz.Policy, d))
			s := f.Signal(r, 1, biz.Raise)
			c := f.Command(s.ActionID, "signal", "applied")
			ctx, e, m := f.Context(t), f.Engine, f.Memory
			initial := len(m.Calls)
			e.Store = interrupted{Store: m, stop: stage}
			_, err := e.Apply(ctx, c, s)
			require.ErrorIs(t, err, biz.ErrUnavailable)
			require.Len(t, m.Calls, initial)
			require.Empty(t, m.Keys)
			require.Empty(t, m.Cursors)
			require.Empty(t, m.History)
			require.Empty(t, m.Signals)
			require.Empty(t, m.Instances)
			require.Empty(t, m.Candidates)
			require.Empty(t, m.Timers)
			require.Empty(t, m.Changes)
			require.Empty(t, f.Changes)
			e.Store = m
			result, err := e.Apply(ctx, c, s)
			require.NoError(t, err)
			require.False(t, result.Duplicate)
			replay, err := e.Apply(ctx, c, s)
			require.NoError(t, err)
			require.True(t, replay.Duplicate)
			require.Equal(t, result.AlarmID, replay.AlarmID)
			require.Len(t, m.Calls, initial+1)
			require.Len(t, m.History, 1)
			require.Len(t, m.Candidates, 1)
			require.Len(t, m.Timers, 1)
			require.Len(t, f.Changes, 1)
		})
	}
}

func TestRollbackDispatch(t *testing.T) {
	for _, stage := range []string{"members", "lock members", "issue", "queue", "audit"} {
		t.Run(stage, func(t *testing.T) {
			f, r := fixture(t)
			result := f.Apply(t, f.Signal(r, 1, biz.Raise))
			w := workOf(t, f, biz.Dispatch)
			e, m := f.Engine, f.Memory
			e.Store = interrupted{Store: m, stop: stage}
			require.ErrorIs(t, e.Process(t.Context(), w), biz.ErrUnavailable)
			require.Empty(t, m.Notices)
			require.Empty(t, one(t, m.Candidates).NotificationID)
			require.Len(t, m.History, 1)
			e.Store = m
			f.Clock.Advance(2 * time.Second)
			f.Drain(t)
			delivered := one(t, m.Candidates)
			require.Equal(t, result.AlarmID, delivered.AlarmID)
			require.Equal(t, one(t, m.Notices).ID, delivered.NotificationID)
			require.Len(t, m.History, 2)
		})
	}
}

func TestRollbackPublish(t *testing.T) {
	for _, stage := range []string{"resource", "release", "queue", "request", "audit"} {
		t.Run(stage, func(t *testing.T) {
			f := testutil.New()
			r := f.Create(t, biz.Policy, f.Definition())
			ctx, e, m := f.Context(t), f.Engine, f.Memory
			e.Store = interrupted{Store: m, stop: stage}
			c := f.Command(r.ID, "policy", "published")
			input := biz.Publication{Kind: r.Kind, Expected: r.Revision}
			before := m.Configs[r.ID]
			_, err := e.Publish(ctx, c, input)
			require.ErrorIs(t, err, biz.ErrUnavailable)
			require.Empty(t, m.Versions)
			require.Empty(t, m.Queue)
			require.Equal(t, before, m.Configs[r.ID])
			e.Store = m
			_, err = e.Publish(ctx, c, input)
			require.NoError(t, err)
			require.Len(t, m.Versions, 1)
			f.Drain(t)
			require.Equal(t, biz.Active, m.Configs[r.ID].Status)
		})
	}
}

func TestRollbackManage(t *testing.T) {
	for _, stage := range []string{"resource", "release", "awake", "queue", "audit"} {
		t.Run(stage, func(t *testing.T) {
			f, r := prepared(t)
			w := workOf(t, f, biz.Sync)
			e, m := f.Engine, f.Memory
			e.Store = interrupted{Store: m, stop: stage}
			require.ErrorIs(t, e.Process(t.Context(), w), biz.ErrUnavailable)
			require.Equal(t, r, m.Configs[r.ID])
			binding := f.Managed[r.Desired]
			require.NotEmpty(t, binding.BindingID)
			e.Store = m
			f.Clock.Advance(2 * time.Second)
			f.Drain(t)
			require.Equal(t, biz.Active, m.Configs[r.ID].Status)
			require.Equal(t, binding, f.Managed[r.Desired])
		})
	}
}
