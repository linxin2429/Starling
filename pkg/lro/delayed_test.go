package lro

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/mq"
)

// 外部自定义的 StepContext 可以只支持原有接口。
type immediateOnly struct{ StepContext }

func TestAdvanceAt(t *testing.T) {
	t.Parallel()
	at := t0.In(time.FixedZone("UTC+8", 8*3600)).Add(time.Nanosecond)
	for _, tc := range []struct {
		name                  string
		immediate, finalizing bool
		progress              int
		when, want            time.Time
		fail                  bool
	}{
		{name: "未指定", immediate: true},
		{name: "不能静默提前", immediate: true, when: at, fail: true},
		{name: "收尾步骤", finalizing: true, when: at, fail: true},
		{name: "进度错误", progress: 101, when: at, fail: true},
		{name: "原时刻", when: t0, want: t0},
		{name: "微秒上取整", when: at, want: t0.Add(time.Microsecond)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &stepContext{finalizing: tc.finalizing}
			var sc StepContext = c
			if tc.immediate {
				sc = immediateOnly{c}
			}
			err := AdvanceAt(sc, []byte("{}"), nil, tc.progress, tc.when)
			if tc.fail {
				require.ErrorIs(t, err, ErrInvalidTask)
				require.Equal(t, outNone, c.kind)
				return
			}
			require.NoError(t, err)
			require.Equal(t, outAdvance, c.kind)
			require.ErrorIs(t, AdvanceAt(sc, nil, nil, 1, t0.Add(time.Hour)), ErrInvalidTask)
			require.Equal(t, tc.want, c.notBefore)
		})
	}
}

type delayedEvents struct {
	memEvents
	at []time.Time
}

func (w *delayedEvents) AddAt(ctx context.Context, tx *gorm.DB, ev mq.Event, at time.Time) error {
	if err := w.memEvents.AddAt(ctx, tx, ev, at); err != nil {
		return err
	}
	w.at = append(w.at, at)
	return nil
}

func TestAdvanceAtTransaction(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	writer := &delayedEvents{memEvents: memEvents{db: e.db}}
	e.store.events = writer
	at := t0.Add(13 * time.Second)
	step := &funcStep{apply: func(_ context.Context, t *Task, _ any, sc StepContext) error {
		if t.Step == 0 {
			return AdvanceAt(sc, []byte(`{"page":4}`), nil, 60, at)
		}
		return sc.Advance(nil, nil, 80)
	}}
	r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step)})
	task := e.create(t, tenantA, "import")
	first := message(t, e.db.popEvent(t))
	e.db.addErr = errCommit
	require.ErrorIs(t, r.handle(t.Context(), first, 1), errCommit)
	require.Equal(t, StateQueued, e.db.task(task.ID).State)
	require.Zero(t, e.db.eventCount())
	e.db.addErr = nil
	require.NoError(t, r.handle(t.Context(), first, 2))
	require.ErrorIs(t, r.handle(t.Context(), first, 3), mq.ErrSkip)
	got := e.db.task(task.ID)
	require.Equal(t, int64(1), got.Step)
	require.JSONEq(t, `{"page":4}`, string(got.Checkpoint))
	require.Equal(t, 60, got.ProgressPercent)
	require.Equal(t, t0, got.ProgressTime)
	require.Equal(t, 1, e.db.eventCount())
	e.clock.Advance(at.Sub(t0))
	require.NoError(t, deliver(t, e, r, 1))
	require.Equal(t, []time.Time{{}, at, {}}, writer.at)
}
