package job

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
)

func running(op Operation) Job {
	return Job{
		State: Running, Operation: op, StartAt: time.Unix(1, 0), ResolvedAt: time.Unix(2, 0),
		MinFinished: 10, FailureThresholdPercent: 20, EvaluationRound: 1, RatePerMinute: 1000,
		MaxInFlight: 5000, MaxInFlightPerGateway: 16, ExecutionTimeout: time.Hour,
	}
}

func TestLifecycle(t *testing.T) {
	now := time.Unix(100, 0)
	j := Job{State: Scheduled, StartAt: now, EvaluationRound: 1}
	who := Authorizer{Type: "user", ID: uuid.UUID{1}}
	require.False(t, j.Begin(now.Add(-1)))
	require.NoError(t, j.Pause(User, ""))
	require.NoError(t, j.Pause(User, ""))
	require.False(t, j.Begin(now))
	require.NoError(t, j.Resume(now.Add(-1), who, false))
	require.Equal(t, Scheduled, j.State)
	require.True(t, j.Begin(now))
	require.False(t, j.Begin(now))
	require.NoError(t, j.Pause(AuthorizationRevoked, ""))
	require.False(t, j.Resolved(now))
	require.NoError(t, j.Resume(now, who, false))
	require.Equal(t, Resolving, j.State)
	require.True(t, j.Resolved(now))
	require.Equal(t, Running, j.State)
	require.False(t, j.Evaluate(now, Progress{Round: 2}))
	require.Equal(t, Running, j.State)
	require.False(t, j.Evaluate(now, Progress{Round: 3}))
	require.Equal(t, Completed, j.State)
	require.Error(t, j.Pause(User, ""))
	require.Error(t, j.Cancel(true, ""))
	require.Error(t, j.Resume(now, who, false))
	require.False(t, j.Evaluate(now.Add(time.Hour), Progress{Round: 3}))
	require.True(t, now.Equal(j.FinishedAt))
}

func TestCancellation(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(Message)
	require.Error(t, j.Cancel(false, "JOB_TARGET_INVALID"))
	require.NoError(t, j.Pause(OperationInvalid, "NOT_FOUND"))
	require.NoError(t, j.Cancel(false, ""))
	require.Empty(t, j.ErrorReason)
	require.False(t, j.Evaluate(now, Progress{Round: 1, InProgress: 1}))
	require.Equal(t, Canceling, j.State)
	require.NoError(t, j.Cancel(true, ""))
	require.NoError(t, j.Cancel(false, ""))
	require.True(t, j.CancelForce)
	require.False(t, j.Evaluate(now, Progress{Round: 1}))
	require.Equal(t, JobCanceled, j.State)
	require.NoError(t, j.Cancel(true, ""))

	j = Job{State: Resolving, EvaluationRound: 1}
	require.Error(t, j.Pause(TargetInvalid, ""))
	require.NoError(t, j.Cancel(false, "JOB_TARGET_INVALID"))
	require.False(t, j.Evaluate(now, Progress{Round: 1}))
	require.Equal(t, JobFailed, j.State)
	require.Equal(t, "JOB_TARGET_INVALID", j.ErrorReason)
}

func TestContinuousAndExpiry(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(Message)
	j.Continuous = true
	j.EndAt = now.Add(time.Minute)
	require.True(t, j.Evaluate(now, Progress{Round: 1}))
	require.NoError(t, j.Pause(User, ""))
	require.False(t, j.Evaluate(now, Progress{Round: 1}))
	require.Error(t, j.Resume(j.EndAt, Authorizer{}, false))
	require.False(t, j.Evaluate(j.EndAt, Progress{Round: 1, Ready: 1}))
	require.Equal(t, Paused, j.State)
	require.False(t, j.Evaluate(j.EndAt, Progress{Round: 1}))
	require.Equal(t, Completed, j.State)
	require.Empty(t, j.PauseReason)
}

func TestAdvance(t *testing.T) {
	now := time.Unix(100, 0)
	actor := Authorizer{Type: "user", ID: uuid.UUID{2}}
	for _, tc := range []struct {
		reason  PauseReason
		advance bool
		want    int
	}{
		{StageCompleted, false, 1},
		{StageCompleted, true, 1},
		{FailureRate, true, 1},
		{User, true, 1},
		{OperationInvalid, false, 0},
		{User, false, 0},
	} {
		j := running(OTAUpgrade)
		j.State, j.PauseReason = Paused, tc.reason
		j.StageDrainedAt, j.ErrorReason = now, "NOT_FOUND"
		j.Stages = []Stage{{Count: 1}}
		require.NoError(t, j.Resume(now, actor, tc.advance))
		require.NoError(t, j.Resume(now, actor, tc.advance))
		require.Equal(t, Running, j.State)
		require.Equal(t, actor, j.Authorizer)
		require.Equal(t, tc.want, j.StageIndex)
		require.Equal(t, 2, j.EvaluationRound)
		require.Empty(t, j.ErrorReason)
		require.True(t, j.StageDrainedAt.IsZero())
	}
	j := Job{State: Paused}
	require.True(t, errorx.IsReason(j.Resume(now, actor, true), errorx.ReasonInvalidArgument))
	j.Stages = []Stage{{Count: 1}}
	require.True(t, errorx.IsReason(j.Resume(now, actor, true), "JOB_STATE_CONFLICT"))
	j.ResolvedAt, j.StageIndex = now, 1
	require.True(t, errorx.IsReason(j.Resume(now, actor, true), "JOB_STATE_CONFLICT"))
	j.State = Running
	require.Error(t, j.Pause(StageCompleted, ""))
}

func TestStageObservation(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(Message)
	j.Stages = []Stage{{Percent: 1, Observe: time.Minute}, {Percent: 2, Manual: true}}
	p := Progress{Round: 1, Waiting: 100, Released: 1, Succeeded: 1}
	require.True(t, j.Evaluate(now, p))
	p.Succeeded, p.Waiting, p.Released = 2, 99, 2
	require.False(t, j.Evaluate(now, p))
	require.True(t, now.Equal(j.StageDrainedAt))
	require.False(t, j.Evaluate(now.Add(time.Minute-1), p))
	require.Equal(t, 0, j.StageIndex)
	require.False(t, j.Evaluate(now.Add(time.Minute), p))
	require.Equal(t, 1, j.StageIndex)
	require.Equal(t, 2, j.EvaluationRound)
	p.Round, p.Succeeded, p.Waiting, p.Released = 2, 3, 98, 3
	require.False(t, j.Evaluate(now.Add(time.Minute), p))
	require.Equal(t, StageCompleted, j.PauseReason)
	require.NoError(t, j.Resume(now.Add(time.Minute), Authorizer{ID: uuid.UUID{1}}, true))
	require.Equal(t, 2, j.StageIndex)
	require.Equal(t, 3, j.EvaluationRound)
}

func TestTripWhenIdle(t *testing.T) {
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		waiting, retry, inflight, samples, failures, limit int64
		trip                                               bool
	}{
		{90, 0, 0, 10, 2, 0, true},
		{90, 0, 0, 10, 1, 0, false},
		{0, 10, 0, 10, 2, 0, true},
		{0, 0, 5, 10, 2, 0, true},
		{90, 0, 0, 5, 1, 5, true},
		{90, 0, 0, 5, 1, 0, false},
		{90, 0, 0, 0, 0, 5, false},
		{90, 0, 1, 5, 1, 5, false},
	} {
		j := running(Message)
		j.Window = closed(t)
		p := Progress{
			Round: 1, Waiting: tc.waiting, Retrying: tc.retry, InProgress: tc.inflight,
			Released: 5 + tc.inflight, Evaluated: tc.samples, EvaluatedFailed: tc.failures,
		}
		if tc.limit != 0 {
			j.Stages = []Stage{{Count: tc.limit}}
		}
		b := j.Budget(now, p, 10, 10)
		require.Zero(t, b.Limit(Ready))
		require.Equal(t, tc.trip, j.State == Paused)
		if tc.trip {
			require.Equal(t, FailureRate, j.PauseReason)
			require.Equal(t, Trip{now, tc.samples, tc.failures, p.Released, p.InFlight()}, j.LastTrip)
			require.NoError(t, j.Resume(now, Authorizer{ID: uuid.UUID{1}}, false))
			p.Round, p.Evaluated, p.EvaluatedFailed = 2, 0, 0
			j.Evaluate(now, p)
			require.Equal(t, Running, j.State)
			if tc.limit != 0 {
				require.Equal(t, 1, j.StageIndex)
			}
		}
	}
}
