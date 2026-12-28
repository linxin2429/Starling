//go:build integration

package data

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
)

const (
	releasePrepared   = "prepared"
	releaseActivating = "activating"
	releaseSwitched   = "one_switched"
	releaseDurable    = "rule-task-publish"
)

type releaseChild struct {
	IDs                  releaseIDs
	At                   time.Time
	DSN, Password, NATS  string
	Point, Task, Release string
}

type releaseProof struct {
	Replica, Task, Release, State string
	Step, Generation, Ready       int64
	Cursor, Total                 int
	EffectiveAt                   time.Time
	Selected                      []string
	Failure                       string
}

type pausedPublication struct {
	PublishStep
	replica *releaseReplica
	cfg     releaseChild
}

func (s pausedPublication) Prepare(ctx context.Context, task *lro.Task) (any, error) {
	work, err := s.PublishStep.Prepare(ctx, task)
	if err == nil && task.Step == 1 && s.cfg.Point == releasePrepared {
		s.stop(ctx, task)
	}
	return work, err
}

func (s pausedPublication) Apply(
	ctx context.Context, tx *gorm.DB, task *lro.Task, work any, sc lro.StepContext,
) error {
	err := s.PublishStep.Apply(ctx, tx, task, work, sc)
	if err == nil && task.Step == 1 && s.cfg.Point == releaseActivating {
		s.stop(ctx, task)
	}
	return err
}

func (s pausedPublication) committed(ctx context.Context, task *lro.Task, state lro.State) error {
	if state == lro.StateSucceeded && s.cfg.Point == releaseSwitched {
		s.stop(ctx, task)
	}
	return nil
}

// 激活中断的查询必须使用当前事务。子进程可见 COMMITTED、父进程仍可见 PREPARING，
// 因此能区分提交前的真实断点与任意一次提前退出。
func (s pausedPublication) stop(ctx context.Context, task *lro.Task) {
	r := s.replica
	p := releaseProof{Replica: r.name, Task: task.ID.String(), Step: task.Step}
	var pos catalog.Checkpoint
	if err := decode(task.Checkpoint, &pos); err != nil {
		p.Failure = "checkpoint"
	}
	p.Cursor, p.Total = pos.Cursor, pos.Total
	next, err := r.reader.Head(ctx, r.Tenant, r.Policy, 2)
	if err != nil || next.ID != s.cfg.Release || next.TaskID != s.cfg.Task || next.ID != pos.Release {
		p.Failure = "release"
	}
	p.Release, p.Generation, p.State = next.ID, next.Generation, next.State
	p.EffectiveAt, p.Ready = next.EffectiveAt, next.ReadyCount
	if s.cfg.Point == releaseSwitched && p.Failure == "" {
		r.clock.Advance(next.EffectiveAt.Sub(r.clock.Now()))
		for _, offset := range []time.Duration{-time.Millisecond, 0, time.Millisecond} {
			b, e := r.selectAt(ctx, r.A, next.EffectiveAt.Add(offset))
			if e != nil || b.CatalogGeneration != next.Generation {
				p.Failure = "index"
				break
			}
			p.Selected = append(p.Selected, b.VersionID)
		}
	}
	testutil.CrashPoint(s.cfg.Point, p)
}

func TestReleaseCrashChild(t *testing.T) {
	cfg := testutil.CrashInput[releaseChild](t)
	dbc := db.DefaultConfig("rule")
	dbc.DSN, dbc.Password = cfg.DSN, cfg.Password
	pool, err := db.Open(t.Context(), dbc)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	r := openReplica(t, pool, cfg.IDs, cfg.At)
	step := pausedPublication{PublishStep: PublishStep{Catalog: r.cat}, replica: r, cfg: cfg}
	r.jobs(t, step.committed)
	conn := releaseConnection(t, cfg.NATS)
	runner := r.runner(t, conn, step)
	require.NoError(t, runner.Run(t.Context()))
}

func (r *releaseReplica) runner(t *testing.T, bus *mq.Conn, step lro.Step) *lro.Runner {
	t.Helper()
	runner, err := lro.NewRunner(bus, r.reader.Jobs, lro.NewTransactor(r.reader.DB), lro.RunnerOptions{
		Kind: "publish", Steps: func(*lro.Task) (lro.Step, error) { return step, nil },
		Consumer: mq.ConsumerSpec{
			Durable: releaseDurable, BatchSize: 1, Concurrency: 1,
			MaxDeliver: 5, AckWait: 3 * time.Second, HandlerTimeout: 2 * time.Second,
		},
	})
	require.NoError(t, err)
	return runner
}

func releaseConnection(t *testing.T, url string) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		require.NoError(t, conn.Close(ctx))
	})
	return conn
}

func startReleaseComponent(t *testing.T, run func(context.Context) error) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var g errgroup.Group
	g.Go(func() error { return run(ctx) })
	stop := sync.OnceFunc(func() { cancel(); require.NoError(t, g.Wait()) })
	t.Cleanup(stop)
	return stop
}

func releaseBus(t *testing.T, app *db.DB) (*mq.Conn, string) {
	t.Helper()
	url := mqtest.StartNATS(t)
	bus := releaseConnection(t, url)
	opt := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(t.Context(), bus.JetStream(), mq.TasksStream(opt),
		mq.AuditStream(opt), mq.DLQStream(opt), mq.RuleExecStream(opt)))
	elect, err := leader.New(t.Context(), bus.JetStream(),
		leader.Config{Bucket: "release_crash", TTL: 2 * time.Second}, "outbox.rule", idgen.NewString())
	require.NoError(t, err)
	cfg := outbox.RelayConfig{PollInterval: 10 * time.Millisecond, MaxIdleInterval: 50 * time.Millisecond}
	publisher := mq.NewPublisher(bus, mq.PublisherOptions{Service: "rule"})
	relay, err := outbox.NewRelay(app.Gorm(), publisher, elect, "rule", cfg,
		outbox.WithRuleArchivePositions(cfg, wd.ArchiveGuard, wd.ArchiveEpoch(bus)))
	require.NoError(t, err)
	startReleaseComponent(t, relay.Run)
	return bus, url
}

func (r *releaseReplica) recoverTask(t *testing.T, bus *mq.Conn, version int64) catalog.Release {
	t.Helper()
	runner := r.runner(t, bus, PublishStep{Catalog: r.cat})
	stop := startReleaseComponent(t, runner.Run)
	var active catalog.Release
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		row, err := r.reader.Head(t.Context(), r.Tenant, r.Policy, version)
		require.NoError(c, err)
		require.Equal(c, "COMMITTED", row.State, row.Failure)
		con, err := bus.JetStream().Consumer(t.Context(), mq.StreamTasks, releaseDurable)
		require.NoError(c, err)
		info, err := con.Info(t.Context())
		require.NoError(c, err)
		require.Zero(c, info.NumPending)
		require.Zero(c, info.NumAckPending)
		require.Equal(c, info.Delivered.Stream, info.AckFloor.Stream)
		active = row
	}, 25*time.Second, 30*time.Millisecond, fmt.Sprintf("恢复发布 %d", version))
	stop()
	return active
}
