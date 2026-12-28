package workflow

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/rule/conf"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type queue struct {
	wf.Store
	tenants    []string
	inspected  chan string
	keys       []string
	pendingErr error
}

func (q *queue) Tenants(context.Context, string, int) ([]string, error) { return q.tenants, nil }
func (q *queue) Pending(context.Context, string) ([]string, error)      { return q.keys, q.pendingErr }

func (q *queue) CleanArchive(context.Context, string) error { return nil }

func (q *queue) Inspect(_ context.Context, tenant string, _ time.Time) error {
	q.inspected <- tenant
	return nil
}

func (q *queue) Claim(context.Context, string, string, int) ([]wf.Action, error) {
	return []wf.Action{{PreparationFailure: "ROLLOUT_DISABLED"}}, nil
}

func (q *queue) Progress(context.Context, wf.Action) (wf.Execution, *wf.Result, error) {
	return wf.Execution{}, nil, nil
}
func (q *queue) Apply(context.Context, wf.Transition, wf.Destinations) error         { return nil }
func (q *queue) ClaimTimers(context.Context, string, string, int) ([]wf.Wake, error) { return nil, nil }

func (q *queue) ClaimCron(context.Context, string) (wf.Cron, bool, error) {
	return wf.Cron{}, false, nil
}

func (q *queue) ClaimOccurrence(context.Context, string) (wf.Occurrence, bool, error) {
	return wf.Occurrence{}, false, nil
}

func (q *queue) NextChange(context.Context, string) (wf.Input, bool, error) {
	return wf.Input{}, false, nil
}

func (q *queue) ClaimAlarmCheck(context.Context, string) (wf.AlarmCheck, bool, error) {
	return wf.AlarmCheck{}, false, nil
}

func (q *queue) ClaimArchive(context.Context, string, bool) ([]wf.ArchiveRecord, error) {
	return nil, nil
}

func (q *queue) ClaimReplay(context.Context, string) (wf.Replay, bool, error) {
	return wf.Replay{}, false, nil
}

func TestWorkerShutdownAndFairness(t *testing.T) {
	q := &queue{tenants: []string{uid()}, inspected: make(chan string, 1)}
	clk := clock.NewFake(now())
	w := &Workers{
		Engine: wf.New(wf.Dependencies{Store: q, Clock: clk}), Queue: q, Clock: clk,
		Logger: slog.New(slog.DiscardHandler),
		Config: conf.Workflow{
			Actions: 10, Commands: 1, Scripts: 1, Receipts: 1, Schedulers: 1,
			PollInterval: time.Second,
		},
	}
	require.Equal(t, "rule-workflow", w.Name())
	jobs := w.pools()
	require.Same(t, jobs["ARCHIVE"], jobs["RECHECK"])
	require.Equal(t, 4, jobs["ARCHIVE"].free)
	pool := jobs["ACTION"]
	require.Equal(t, 8, pool.reserve("a"))
	require.Zero(t, pool.reserve("a"))
	require.Equal(t, 2, pool.reserve("b"))
	require.Zero(t, pool.reserve("c"))
	pool.release("a", 8)
	pool.release("b", 2)
	require.Equal(t, 10, pool.free)
	for name := range jobs {
		q.keys = append(q.keys, name)
	}
	q.keys = append(q.keys, "UNKNOWN")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var g errgroup.Group
	g.Go(func() error { return w.Run(ctx) })
	select {
	case tenant := <-q.inspected:
		require.Equal(t, q.tenants[0], tenant)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	require.NoError(t, g.Wait())
	q.pendingErr = errorx.Unavailable(errorx.ReasonUnavailable, "队列繁忙")
	w.launch(t.Context(), &g, jobs, q.tenants[0])
}
