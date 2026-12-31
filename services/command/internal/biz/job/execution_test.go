package job

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func claim(t *testing.T, j *Job, e *Execution, now time.Time) Lease {
	t.Helper()
	b := j.Budget(now, Contribution(e, j.EvaluationRound), 1, 1)
	mid := uuid.UUID{1, byte(e.Attempt)}
	l, ok := b.Claim(e, mid, uuid.Nil, 0)
	require.True(t, ok)
	return l
}

func TestTransitionMatrix(t *testing.T) {
	now := time.Unix(1000, 0)
	j := running(OTAUpgrade)
	states := []ExecutionState{Waiting, Ready, Retrying, Releasing, InProgress, Succeeded, Failed, Rejected, TimedOut, Canceled}
	for _, s := range states {
		e := Execution{State: s, Attempt: 1, MessageID: uuid.UUID{1}}
		if s != Ready && s != Waiting {
			e.StageIndex = new(int)
		}
		before := e
		require.Equal(t, s == Waiting, e.Online(j.Operation, now, 5*time.Second))
		e = before
		require.Equal(t, s == Ready || s == Retrying, e.Offline())
		e = before
		b := j.Budget(now, Progress{Round: 1, Ready: 1}, 1, 1)
		_, ok := b.Claim(&e, uuid.UUID{1}, uuid.Nil, 0)
		require.Equal(t, s == Ready || s == Retrying, ok)
		e = before
		pending := s == Ready || s == Waiting || s == Retrying || s == Releasing || s == InProgress
		require.Equal(t, pending, e.Cancel(now, "JOB_CANCELED") == Archive)
		for _, to := range states {
			e = before
			got := e.Apply(&j, now, Report{Attempt: 1, State: to})
			checkTransition(t, pending, s, to, got)
			if got == Conflict || got == Duplicate {
				require.Equal(t, before, e)
			}
			if got == Archive {
				require.Equal(t, to, e.State)
			}
		}
	}
}

func checkTransition(t *testing.T, pending bool, from, to ExecutionState, got Change) {
	t.Helper()
	switch {
	case !pending && from == to:
		require.Equal(t, Duplicate, got)
	case !pending:
		require.Equal(t, Conflict, got)
	case to == Succeeded || to == Failed:
		require.Equal(t, Archive, got)
	case to == InProgress:
		require.Equal(t, Updated, got)
	default:
		require.Equal(t, Conflict, got)
	}
}

func TestRetryAndReplay(t *testing.T) {
	j := running(Message)
	j.MaxRetries = 1
	now := time.Unix(100, 0)
	e := NewExecution(now, Message, false)
	require.Equal(t, Waiting, e.State)
	require.True(t, e.Online(j.Operation, now, 5*time.Second))
	now = now.Add(5 * time.Second)
	l := claim(t, &j, &e, now)
	require.Equal(t, Updated, e.Apply(&j, now, Report{Attempt: 1, State: InProgress, Progress: 10}))
	require.Equal(t, Conflict, l.Finish(&e, &j, now, Dispatch{Result: Unsent}))
	require.True(t, e.DeviceStartedAt.Equal(now))
	require.Equal(t, Conflict, e.Apply(&j, now, Report{Attempt: 1, State: InProgress, Progress: 101}))
	failure := Report{Attempt: 1, State: Failed, Progress: 42, Details: "{}", Reason: "ERROR"}
	require.Equal(t, Archive, e.Apply(&j, now, failure))
	require.Equal(t, Conflict, e.Apply(&j, now, failure))
	require.Equal(t, Retrying, e.State)
	require.Equal(t, uuid.Nil, e.MessageID)
	require.True(t, e.NextAt.Equal(now.Add(time.Minute)))
	before := e
	require.True(t, e.Offline())
	require.True(t, e.Online(j.Operation, before.NextAt, 5*time.Second))
	require.Equal(t, Retrying, e.State)
	now = e.NextAt
	l = claim(t, &j, &e, now)
	require.Equal(t, 2, e.Attempt)
	require.Zero(t, e.Progress)
	require.Empty(t, e.StatusDetails)
	require.True(t, e.DeviceStartedAt.IsZero())
	require.Empty(t, e.ErrorReason)
	require.Equal(t, Conflict, e.Apply(&j, now, failure))
	require.Equal(t, Updated, l.Finish(&e, &j, now, Dispatch{Result: Unconfirmed, SentAt: now}))
	require.True(t, e.DeliveryUnconfirmed)
	require.Equal(t, Archive, e.Apply(&j, now, Report{Attempt: 2, State: Succeeded}))
	require.Equal(t, Duplicate, e.Apply(&j, now, Report{Attempt: 2, State: Succeeded}))
	delta := Delta(&before, &e, 1)
	require.Zero(t, delta.Evaluated)
	require.Equal(t, int64(-1), delta.EvaluatedFailed)
	require.Zero(t, delta.Released)
	require.Equal(t, int64(1), delta.Succeeded)
}

func TestLateSuccess(t *testing.T) {
	j := running(Message)
	j.MaxRetries = 2
	now := time.Unix(100, 0)
	e := NewExecution(now, Message, true)
	l := claim(t, &j, &e, now)
	require.Equal(t, Updated, l.Finish(&e, &j, now, Dispatch{Result: Written, SentAt: now}))
	require.Equal(t, Conflict, e.Expire(&j, now))
	now = e.DeadlineAt
	require.Equal(t, Archive, e.Expire(&j, now))
	require.Equal(t, Retrying, e.State)
	require.True(t, e.Offline())
	require.Equal(t, Conflict, e.Apply(&j, now, Report{Attempt: 1, State: Failed}))
	require.Equal(t, Updated, e.Apply(&j, now, Report{Attempt: 1, State: Succeeded}))
	require.Equal(t, Succeeded, e.State)
	require.Equal(t, Conflict, e.Expire(&j, now))
	require.Equal(t, Succeeded, e.LastResult)
}

func TestTransientBackoff(t *testing.T) {
	j := running(Message)
	j.MaxRetries = 1
	e := NewExecution(time.Unix(100, 0), Message, true)
	failure := Dispatch{Result: Transient, Reason: "DEVICE_NOT_SUBSCRIBED"}
	for i := range 5 {
		now := e.NextAt
		l := claim(t, &j, &e, now)
		require.Equal(t, 1, e.Attempt)
		require.Equal(t, uuid.UUID{1}, e.MessageID)
		result := l.Finish(&e, &j, now, failure)
		if i < 4 {
			require.Equal(t, Updated, result)
			require.True(t, e.NextAt.Equal(now.Add(30*time.Second<<i)))
			require.Equal(t, Ready, e.State)
			require.Nil(t, e.StageIndex)
		} else {
			require.Equal(t, Archive, result)
			require.Equal(t, Retrying, e.State)
		}
	}
	now := e.NextAt
	e.NotifiedAt, e.ConflictJobID, e.DeliveryUnconfirmed = now, uuid.UUID{9}, true
	l := claim(t, &j, &e, now)
	require.Equal(t, 2, e.Attempt)
	require.Equal(t, uuid.Nil, e.ConflictJobID)
	require.False(t, e.DeliveryUnconfirmed)
	require.True(t, e.NotifiedAt.IsZero())
	require.Equal(t, Updated, l.Finish(&e, &j, now, failure))
	require.Equal(t, Retrying, e.State)
	require.Equal(t, 1, e.ReleaseTries)
	require.NotNil(t, e.StageIndex)
	require.True(t, e.NextAt.Equal(now.Add(30*time.Second)))
}

func TestOfflineAndCleanup(t *testing.T) {
	j := running(Message)
	now := time.Unix(100, 0)
	e := NewExecution(now, Message, true)
	l := claim(t, &j, &e, now)
	require.Equal(t, Updated, l.Finish(&e, &j, now, Dispatch{Result: NoSession}))
	require.Equal(t, Waiting, e.State)
	require.Nil(t, e.StageIndex)
	require.True(t, e.Online(j.Operation, now, 5*time.Second))
	now = e.NextAt
	l = claim(t, &j, &e, now)
	require.Equal(t, Conflict, e.Sweep(&j, now))
	require.NoError(t, j.Pause(User, ""))
	_, ok := e.TakeOver(&j, e.NextAt)
	require.False(t, ok)
	require.NoError(t, j.Cancel(false, ""))
	require.Equal(t, Conflict, e.Sweep(&j, now))
	require.Equal(t, Archive, e.Sweep(&j, l.until))
	require.Equal(t, Canceled, e.State)
	require.Equal(t, "JOB_CANCELED", e.ErrorReason)
	require.NotNil(t, e.StageIndex)
	j.EndAt = now
	j.State = Paused
	e = NewExecution(now, ShadowUpdate, false)
	require.Equal(t, Ready, e.State)
	require.Equal(t, Updated, e.Sweep(&j, now))
	require.Equal(t, "JOB_ENDED", e.ErrorReason)
	e = Execution{State: InProgress, Attempt: 1, MessageID: uuid.UUID{1}}
	require.Equal(t, Updated, e.Cancel(now, "DEVICE_DELETED"))
}

func TestCommandAndDirectResults(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(PropertySet)
	e := NewExecution(now, j.Operation, true)
	l := claim(t, &j, &e, now)
	require.True(t, e.NextAt.Equal(e.DeadlineAt))
	require.Equal(t, Conflict, e.Expire(&j, e.DeadlineAt))
	require.Equal(t, Updated, l.Finish(&e, &j, now, Dispatch{Result: Unsent}))
	now = e.NextAt
	l = claim(t, &j, &e, now)
	require.Equal(t, 1, e.Attempt)
	require.Equal(t, uuid.UUID{1, 1}, e.MessageID)
	require.Equal(t, Archive, l.Finish(&e, &j, now, Dispatch{Result: DeliveryFailed}))
	require.Equal(t, Failed, e.State)
	j = running(ConfigPush)
	e = NewExecution(now, j.Operation, true)
	l = claim(t, &j, &e, now)
	require.Equal(t, Archive, l.Finish(&e, &j, now, Dispatch{Result: Delivered, WrittenAt: now}))
	require.Equal(t, Succeeded, e.State)
	require.True(t, e.NotifiedAt.Equal(now))
	j = running(Message)
	e = NewExecution(now, j.Operation, true)
	claim(t, &j, &e, now)
	require.Equal(t, Archive, e.Apply(&j, now, Report{Attempt: 1, State: Rejected}))
	require.Equal(t, Rejected, e.State)
}

func TestReceiptBeforeDispatch(t *testing.T) {
	now := time.Unix(100, 0)
	for _, op := range []Operation{ConfigPush, OTAUpgrade, Message} {
		j := running(op)
		e := NewExecution(now, op, true)
		l := claim(t, &j, &e, now)
		require.Equal(t, Conflict, e.Receipt(&j, uuid.UUID{9}, now))
		if op == ConfigPush {
			require.Equal(t, Archive, e.Receipt(&j, e.MessageID, now))
			require.Equal(t, Succeeded, e.State)
		} else {
			require.Equal(t, Updated, e.Receipt(&j, e.MessageID, now))
			require.Equal(t, InProgress, e.State)
			e.DeliveryUnconfirmed = true
			require.Equal(t, Updated, e.Receipt(&j, e.MessageID, now.Add(time.Minute)))
			require.False(t, e.DeliveryUnconfirmed)
			require.True(t, e.DeadlineAt.Equal(now.Add(j.ExecutionTimeout)))
		}
		require.Equal(t, Conflict, l.Finish(&e, &j, now, Dispatch{Result: Unsent}))
	}
}

func TestExpiredUnsentCommand(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(PropertySet)
	e := NewExecution(now, j.Operation, true)
	l := claim(t, &j, &e, now)
	require.Equal(t, Updated, l.Finish(&e, &j, e.DeadlineAt, Dispatch{Result: Unsent}))
	require.Equal(t, Ready, e.State)
	require.Nil(t, e.StageIndex)
	now = e.NextAt
	claim(t, &j, &e, now)
	require.Equal(t, Conflict, e.CommandDispatch(&j, l.mid, now, Dispatch{Result: Unsent}))
	require.Equal(t, Conflict, e.Apply(&j, now, Report{CommandID: l.mid, Attempt: 1, State: Succeeded}))
	require.Equal(t, Updated, e.CommandDispatch(&j, e.MessageID, now, Dispatch{Result: Written, SentAt: now}))
	current := Report{CommandID: e.MessageID, Attempt: 1, State: TimedOut}
	require.Equal(t, Archive, e.Apply(&j, e.DeadlineAt, current))
	require.Equal(t, TimedOut, e.State)

	// 模拟只重新加载了数据库行，原先的协程与租约不再存在。
	now = e.DeadlineAt
	e = NewExecution(now, j.Operation, true)
	claim(t, &j, &e, now)
	require.Equal(t, Updated, e.CommandDispatch(&j, e.MessageID, e.DeadlineAt, Dispatch{Result: Unsent}))
	require.Equal(t, Ready, e.State)
}

func TestDuplicateDuringRetry(t *testing.T) {
	for _, op := range []Operation{Message, OTAUpgrade} {
		now := time.Unix(100, 0)
		j := running(op)
		j.MaxRetries = 1
		e := NewExecution(now, j.Operation, true)
		claim(t, &j, &e, now)
		failure := Report{Attempt: 1, State: Failed}
		require.Equal(t, Archive, e.Apply(&j, now, failure))
		want := Conflict
		if op == OTAUpgrade {
			want = Duplicate
		}
		require.Equal(t, want, e.Apply(&j, now, failure))
		require.True(t, e.Offline())
		require.Equal(t, want, e.Apply(&j, now, failure))
	}
}

func TestTerminalReportAndScan(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(Message)
	e := Execution{State: Succeeded, Attempt: 2}
	require.Equal(t, Duplicate, e.Apply(&j, now, Report{Attempt: 1, State: Succeeded}))
	j.Operation = OTAUpgrade
	require.Equal(t, Conflict, e.Apply(&j, now, Report{Attempt: 1, State: Succeeded}))
}

func TestTerminalRun(t *testing.T) {
	now := time.Unix(100, 0)
	for _, s := range []State{JobCanceled, JobFailed, Completed} {
		j := Job{State: s, FinishedAt: now}
		require.True(t, j.NextRun(now, Progress{}).IsZero())
	}
}

func TestTakeOverDeadline(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(OTAUpgrade)
	e := NewExecution(now, j.Operation, true)
	claim(t, &j, &e, now)
	now = e.DeadlineAt.Add(-4 * time.Second)
	l, ok := e.TakeOver(&j, now)
	require.True(t, ok)
	require.False(t, l.CanSend(now))
}
