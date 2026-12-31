package job

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestProgressProperty(t *testing.T) {
	rng := rand.New(rand.NewPCG(61, 4))
	now := time.Unix(100, 0)
	j := running(Message)
	j.MaxRetries = 2
	var shards [16]Progress
	rows := make([]Execution, 0, 5000)
	// 可选列表只保存还未结束的下标，逐行复算仍包含所有已结束的执行。
	candidates := make([]int, 0, 128)
	delayed := 0
	for step := range 10000 {
		now = now.Add(2 * time.Hour)
		var before Execution
		var e *Execution
		if len(candidates) < 32 || rng.IntN(6) == 0 {
			candidates = append(candidates, len(rows))
			rows = append(rows, NewExecution(now, Message, rng.IntN(3) > 0))
			e = &rows[len(rows)-1]
		} else {
			n := rng.IntN(len(candidates))
			e = &rows[candidates[n]]
			before = *e
			mutate(t, rng, &j, e, now)
			if !e.queued() && !e.active() {
				candidates[n] = candidates[len(candidates)-1]
				candidates = candidates[:len(candidates)-1]
			}
		}
		d := Delta(&before, e, j.EvaluationRound)
		s := rng.IntN(len(shards))
		if rng.IntN(7) == 0 {
			j.EvaluationRound++
			// 同一分片已切到新轮次，旧轮次结果随后写入。
			if d.Evaluated > 0 {
				delayed++
			}
			shards[s].Add(Progress{Round: j.EvaluationRound})
		}
		shards[s].Add(d)
		got := Progress{Round: j.EvaluationRound}
		for i := range shards {
			got.Add(shards[i])
		}
		want := scan(rows, j.EvaluationRound)
		if got != want {
			t.Fatalf("第 %d 次迁移，分片汇总 %+v，逐行统计 %+v", step, got, want)
		}
	}
	require.Positive(t, delayed)
}

func mutate(t *testing.T, rng *rand.Rand, j *Job, e *Execution, now time.Time) {
	t.Helper()
	if rng.IntN(10) == 0 {
		e.Cancel(now, "JOB_CANCELED")
		return
	}
	switch e.State {
	case Waiting:
		require.True(t, e.Online(j.Operation, now, 5*time.Second))
	case Ready, Retrying:
		if rng.IntN(5) == 0 {
			require.True(t, e.Offline())
			return
		}
		claim(t, j, e, now)
	case Releasing, InProgress:
		choices := []ExecutionState{Succeeded, Failed, Rejected}
		if e.State == Releasing {
			choices = append(choices, InProgress)
		}
		if e.State == InProgress && rng.IntN(2) == 0 {
			require.Equal(t, Archive, e.Expire(j, now))
			return
		}
		s := choices[rng.IntN(len(choices))]
		require.NotEqual(t, Conflict, e.Apply(j, now, Report{Attempt: e.Attempt, State: s}))
	default:
		t.Fatal("终态不可迁移")
	}
}

func scan(rows []Execution, round int) Progress {
	p := Progress{Round: round}
	for i := range rows {
		row := &rows[i]
		if row.StageIndex != nil {
			p.Released++
		}
		if row.EvaluationRound == round {
			p.Evaluated++
			if row.LastResult != Succeeded {
				p.EvaluatedFailed++
			}
		}
		switch row.State {
		case Waiting:
			p.Waiting++
		case Ready:
			p.Ready++
		case Retrying:
			p.Retrying++
		case Releasing:
			p.Releasing++
		case InProgress:
			p.InProgress++
		case Succeeded:
			p.Succeeded++
		case Failed:
			p.Failed++
		case TimedOut:
			p.TimedOut++
		case Rejected:
			p.Rejected++
		case Canceled:
			p.Canceled++
		}
	}
	return p
}

func TestStaleDelta(t *testing.T) {
	p := Progress{Round: 3, Evaluated: 1, EvaluatedFailed: 1, Releasing: 1}
	old := running(Message)
	now := time.Unix(100, 0)
	e := Execution{State: Releasing, Attempt: 1, MessageID: uuid.UUID{1}}
	before := e
	require.Equal(t, Archive, e.Apply(&old, now, Report{State: Succeeded, Attempt: 1}))
	p.Add(Delta(&before, &e, 1))
	require.Equal(t, Progress{Round: 3, Evaluated: 1, EvaluatedFailed: 1, Succeeded: 1}, p)
}
