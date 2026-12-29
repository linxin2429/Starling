//go:build integration

package workflow

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestRecomputeRuntimeHandover(t *testing.T) {
	store, clk := integrationStore(t)
	x := newRig(t, store, clk)
	x.device()
	ts := x.startSchedule(t, re.Aggregate)
	remote := &testAggregate{value: 10}
	x.engine.Aggregates = remote
	x.nextOccurrence(t, true)
	x.nextOccurrence(t, true)
	r := x.request()
	id, err := x.engine.Recompute(t.Context(), wf.RecomputeRequest{
		TenantID: x.tenant, RuleID: r.RuleID, BindingID: r.BindingID, OccurrenceID: ts.proof.FireID,
		RequestID: r.RequestID, ActorID: r.ActorID, Reason: "更正", ExpectedRevision: 1, Grant: r.Grant,
	})
	require.NoError(t, err)
	var task *lro.Task
	load := func() error {
		return store.transaction(t.Context(), x.tenant, func(inner context.Context, tx *gorm.DB) error {
			var e error
			task, e = store.Tasks.Get(inner, tx, uuid.MustParse(x.tenant), uuid.MustParse(id))
			return e
		})
	}
	require.NoError(t, load())
	// 同为 UNAVAILABLE 的其他依赖故障仍走普通重投。
	x.cat.reject = unavailable("其他依赖故障")
	step := RecomputeStep{Store: store, Engine: x.engine}
	prepared, err := step.Prepare(t.Context(), task)
	require.ErrorIs(t, err, x.cat.reject)
	frozen := prepared.(part).o
	x.cat.reject = nil
	remote.value = 11
	blocked := x.engine.Dependencies
	blocked.Catalog = &testCatalog{reject: fmt.Errorf("加载目录: %w", catalog.ErrRuntimeUnavailable)}
	unsupported := RecomputeStep{Store: store, Engine: wf.New(blocked)}
	var snapshots []*lro.Task
	stop := runCorrection(t, x, func(s *lro.Task) (lro.Step, error) {
		snapshots = append(snapshots, s)
		// 读取前和发布前各连续五步交给无能力副本，第六步由兼容副本继续。
		if s.Step == 5 || s.Step >= 11 {
			return step, nil
		}
		return unsupported, nil
	})
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		if clk.Waiters() > 0 {
			clk.Advance(time.Second)
		}
		require.NoError(c, load())
		require.True(c, task.State.Terminal())
	}, 25*time.Second, 25*time.Millisecond)
	stop()
	require.Equal(t, lro.StateSucceeded, task.State, "step=%d attempt=%d", task.Step, task.Attempt)
	require.Len(t, snapshots, 12)
	for i, snap := range snapshots {
		require.EqualValues(t, i, snap.Step)
		require.Equal(t, 1, snap.Attempt)
		if i < 6 {
			require.Zero(t, snap.ProgressPercent)
			require.JSONEq(t, "{}", string(snap.Checkpoint))
		} else {
			require.Equal(t, 99, snap.ProgressPercent)
			require.JSONEq(t, fmt.Sprintf(`{"page":%q,"pending":1}`, frozen.PageID), string(snap.Checkpoint))
		}
	}
	require.Equal(t, frozen, remote.page)
	require.JSONEq(t, fmt.Sprintf(`{"task_id":%q,"occurrence_id":%q,"compared":1,
		"difference_count":1,"result_revision":2,"unknown":0}`, id, ts.proof.FireID), string(task.Result))
}

func TestRecomputeRuntimeDeadline(t *testing.T) {
	clk := clock.NewFake(clock.Real().Now().UTC().Truncate(time.Microsecond))
	step := RecomputeStep{Store: NewStore(Options{Clock: clk})}
	task := &lro.Task{TenantID: uuid.MustParse(uid()), ID: uuid.MustParse(uid())}
	o := wf.Occurrence{
		TenantID: task.TenantID.String(), TaskID: task.ID.String(), Deadline: clk.Now().Add(time.Millisecond),
	}
	p := part{o: o, waitRuntime: true}
	sc := &stepTracker{}
	require.NoError(t, step.Apply(t.Context(), nil, task, p, sc))
	require.True(t, o.Deadline.Equal(sc.next))
	clk.Set(o.Deadline)
	err := step.Apply(t.Context(), nil, task, p, &stepTracker{})
	require.Equal(t, "RULE_CORRECTION_EXPIRED", errorx.ReasonOf(err))
}

func runCorrection(t *testing.T, x *rig, pick func(*lro.Task) (lro.Step, error)) func() {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.StartNATS(t)}
	bus, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.Background())) })
	opt := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(t.Context(), bus.JetStream(), mq.TasksStream(opt),
		mq.AuditStream(opt), mq.DLQStream(opt), mq.RuleExecStream(opt), mq.NotifyStream(opt)))
	elect, err := leader.New(t.Context(), bus.JetStream(),
		leader.Config{Bucket: "correction", TTL: 2 * time.Second}, "outbox.rule", uid())
	require.NoError(t, err)
	publisher := mq.NewPublisher(bus, mq.PublisherOptions{Service: "rule"})
	conf := outbox.RelayConfig{}
	relay, err := outbox.NewRelay(x.db.DB.Gorm(), publisher, elect, "rule", conf, outbox.WithClock(x.clk),
		outbox.WithRuleArchivePositions(conf, ArchiveGuard, ArchiveEpoch(bus)))
	require.NoError(t, err)
	runner, err := lro.NewRunner(bus, x.db.Tasks, lro.NewTransactor(x.db.DB), lro.RunnerOptions{
		Kind: "recompute", Steps: pick, Consumer: mq.ConsumerSpec{
			MaxDeliver: 5, BatchSize: 1, Concurrency: 1,
			Retry: mq.Backoff{Base: 20 * time.Millisecond, Max: 100 * time.Millisecond},
		},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	var group errgroup.Group
	group.Go(func() error { return runner.Run(ctx) })
	group.Go(func() error { return relay.Run(ctx) })
	stop := sync.OnceFunc(func() { cancel(); require.NoError(t, group.Wait()) })
	t.Cleanup(stop)
	return stop
}
