package job

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestOTAExposure(t *testing.T) {
	j := running(OTAUpgrade)
	j.Stages = []Stage{{Count: 1}}
	now := time.Unix(100, 0)
	e := NewExecution(now, j.Operation, true)
	for i := range 4 {
		l := claim(t, &j, &e, now)
		require.Equal(t, Updated, l.Finish(&e, &j, now, Dispatch{Result: OTADeferred, Reason: "VERSION_NOT_REPORTED"}))
		require.Nil(t, e.StageIndex)
		require.Equal(t, 0, e.ReleaseTries)
		require.Equal(t, i+1, e.DeferredCount)
		require.True(t, e.NextAt.Equal(now.Add(time.Minute<<i)))
		require.True(t, e.DeadlineAt.IsZero())
		now = e.NextAt
	}
	l := claim(t, &j, &e, now)
	require.Equal(t, 1, e.Attempt)
	require.Equal(t, Conflict, l.Finish(&e, &j, now, Dispatch{Result: Transient}))
	require.Equal(t, Updated, l.Finish(&e, &j, now, Dispatch{Result: OTAPrepared, Reason: "DEVICE_NOT_SUBSCRIBED"}))
	require.Equal(t, InProgress, e.State)
	require.True(t, e.NotifiedAt.IsZero())
	p := Contribution(&e, 1)
	p.Ready = 1
	require.Equal(t, int64(1), p.Released)
	require.Zero(t, j.Budget(now, p, 1, 1).Limit(Ready))
	deadline := e.DeadlineAt
	require.True(t, e.Online(j.Operation, now, 5*time.Second))
	now = e.NextAt
	require.Equal(t, Updated, e.Redeliver(&j, e.MessageID, now, Dispatch{Result: OTAPrepared, WrittenAt: now}))
	require.True(t, e.NotifiedAt.Equal(now))
	require.True(t, deadline.Equal(e.DeadlineAt))
	require.True(t, deadline.Equal(e.NextAt))
	require.Equal(t, Updated, e.Apply(&j, now, Report{Attempt: 1, State: InProgress, Progress: 10}))
	require.True(t, e.Online(j.Operation, now, 5*time.Second))
	require.Equal(t, Archive, e.Redeliver(&j, e.MessageID, e.NextAt, Dispatch{Result: OTAAlreadyApplied}))
	require.Equal(t, 1, e.EvaluationRound)
	require.NotNil(t, e.StageIndex)
}

func TestOTATakeOver(t *testing.T) {
	j := running(OTAUpgrade)
	now := time.Unix(100, 0)
	e := NewExecution(now, j.Operation, true)
	first := claim(t, &j, &e, now)
	deadline := e.DeadlineAt
	require.True(t, first.CanSend(now.Add(55*time.Second)))
	require.False(t, first.CanSend(now.Add(55*time.Second+1)))
	require.Equal(t, Unresolved, first.Finish(&e, &j, now, Dispatch{Result: OTAUnknown}))
	now = first.until
	next, ok := e.TakeOver(&j, now)
	require.True(t, ok)
	require.Equal(t, 1, e.Attempt)
	require.Equal(t, first.mid, e.MessageID)
	require.Equal(t, Conflict, first.Finish(&e, &j, now, Dispatch{Result: OTAAlreadyApplied}))
	require.Equal(t, Unresolved, next.Finish(&e, &j, now, Dispatch{Result: OTADeferred}))
	require.NotNil(t, e.StageIndex)
	require.Equal(t, Releasing, e.State)
	require.NoError(t, j.Pause(User, ""))
	now = now.Add(50 * time.Minute)
	require.Equal(t, Updated, e.Apply(&j, now, Report{Attempt: 1, State: InProgress}))
	require.True(t, deadline.Equal(e.DeadlineAt))
	require.True(t, e.DeadlineAt.Before(deadline.Add(30*time.Second)))
	require.Equal(t, Archive, e.Expire(&j, deadline))
	require.Equal(t, TimedOut, e.State)
	require.NotNil(t, e.StageIndex)
}

func TestOTAFirstAndRetry(t *testing.T) {
	for _, kind := range []Disposition{OTAAlreadyApplied, OTASkipped} {
		for _, path := range []string{"first", "recovered", "retry"} {
			j := running(OTAUpgrade)
			j.MaxRetries = 1
			now := time.Unix(100, 0)
			e := NewExecution(now, j.Operation, true)
			l := claim(t, &j, &e, now)
			switch path {
			case "retry":
				require.Equal(t, Archive, e.Apply(&j, now, Report{Attempt: 1, State: Failed}))
				now = e.NextAt
				l = claim(t, &j, &e, now)
			case "recovered":
				now = e.NextAt
				var ok bool
				l, ok = e.TakeOver(&j, now)
				require.True(t, ok)
			}
			d := Dispatch{Result: kind, Reason: "MODULE_OCCUPIED", ConflictJobID: uuid.UUID{9}}
			require.Equal(t, Archive, l.Finish(&e, &j, now, d))
			require.Equal(t, path == "first", e.StageIndex == nil)
			p := Contribution(&e, 1)
			if kind == OTAAlreadyApplied {
				require.Equal(t, Succeeded, e.State)
				require.Equal(t, int64(1), p.AlreadyApplied)
				require.Equal(t, path != "first", p.Evaluated == 1)
				require.Zero(t, p.EvaluatedFailed)
			} else {
				require.Equal(t, Canceled, e.State)
				require.Equal(t, d.ConflictJobID, e.ConflictJobID)
				require.Equal(t, path == "retry", p.EvaluatedFailed == 1)
			}
		}
	}
}
