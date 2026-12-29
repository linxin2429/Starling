//go:build integration

package crash_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
	"github.com/linxin2429/Starling/services/scheduler/internal/data"
)

// registrationTx 在真实租户事务提交后、登记用例拿到结果前，用另一个只读操作核实持久事实。
type registrationTx struct {
	*node
	key biz.TimerKey
}

func (tx registrationTx) InTx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	if err := tx.store.InTx(ctx, tenant, fn); err != nil {
		return err
	}
	proof, err := tx.calendar.GetTimer(ctx, tx.key)
	if err != nil {
		return err
	}
	if proof.State != biz.Pending {
		return errors.New("登记提交后缺少待发记录")
	}
	testutil.CrashPoint(registered, evidence{Instance: tx.pool.Instance, FireID: proof.FireID})
	return errors.New("登记断点不应返回")
}

// timedSweep 复用真实调度器，观察 PubAck、按版本标记与水位完成的先后顺序。
// 仅测试构建包裹已有端口，不改变持久化和发送逻辑。
type timedSweep struct {
	*data.DueStore
	*data.FirePublisher
	*data.Metrics
	evidence
	before, after func(evidence)
	stop          context.CancelFunc
}

func (s *timedSweep) Publish(ctx context.Context, rows []*biz.Timer) []biz.FireResult {
	results := s.FirePublisher.Publish(ctx, rows)
	for _, r := range results {
		if r.Err == nil {
			s.Published++
			if r.Duplicate {
				s.Duplicates++
			}
		}
	}
	return results
}

func (s *timedSweep) MarkFired(ctx context.Context, refs []biz.FiredRef, at time.Time) ([]uuid.UUID, error) {
	if len(refs) != 1 {
		return nil, errors.New("测试分片应仅有本轮消息")
	}
	s.RowID, s.FireID = refs[0].ID, refs[0].FireID
	if s.before != nil {
		s.before(s.evidence)
	}
	marked, err := s.DueStore.MarkFired(ctx, refs, at)
	if err != nil {
		return nil, err
	}
	s.Marked += len(marked)
	if s.after != nil {
		s.after(s.evidence)
	}
	return marked, nil
}

func (s *timedSweep) Watermark(shard int, at time.Time) {
	s.Metrics.Watermark(shard, at)
	s.stop()
}

func (n *node) sweep(t *testing.T, r *round, step string) evidence {
	t.Helper()
	// 本测试在首轮水位更新时就退出，须先等主库确实到期。推进本地假时钟不会改变 PG 的截止时间。
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var due bool
		err := n.pool.Platform.Conn(t.Context()).Raw("SELECT clock_timestamp() >= ?", r.Spec.FireAt).Row().Scan(&due)
		require.NoError(c, err)
		require.True(c, due)
	}, 5*time.Second, 50*time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	shard := r.Spec.Key.Shard(owner, r.Spec.TenantID)
	var got evidence
	err := n.pool.Contend(ctx, shard, func(term context.Context, lease biz.Lease) {
		run, stop := context.WithCancel(term)
		defer stop()
		s := &timedSweep{
			DueStore: n.due, FirePublisher: n.fires, Metrics: n.pool.Monitor, stop: stop,
			evidence: evidence{Instance: n.pool.Instance, Revision: lease.Revision()},
		}
		switch step {
		case published:
			s.before = func(got evidence) { testutil.CrashPoint(published, got) }
		case canceled:
			s.before = func(got evidence) {
				testutil.CrashReady(got)
				if !testutil.CrashResume[bool](t) {
					panic("取消事务未提交")
				}
			}
			s.after = func(got evidence) { testutil.CrashPoint(canceled, got) }
		}
		dispatch := biz.NewDispatcher(biz.DispatchOptions{
			Clock: n.clock, Logger: n.pool.Logger, Metrics: s, Due: s, Publisher: s, Index: n.index,
			Repo: n.store, Tx: n.store, BatchSize: 10, Concurrency: 1, PublishTimeout: 5 * time.Second,
		})
		dispatch.Run(run, shard, lease)
		got = s.evidence
	})
	require.NoError(t, err)
	require.NoError(t, ctx.Err())
	require.Positive(t, got.Revision)
	return got
}

// TestTimerCrashWorker 是只供本测试包调用的子进程，走真实登记、租约和到期路径。
func TestTimerCrashWorker(t *testing.T) {
	r := testutil.CrashInput[round](t)
	n := r.open(t, r.Original)
	reg := n.calendar.Registrar
	if r.Step == registered {
		reg = n.registrar(registrationTx{node: n, key: r.key()})
	}
	results, err := reg.Schedule(t.Context(), owner, []biz.Spec{r.Spec})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, biz.Created, results[0].Outcome)
	n.clock.Advance(r.Spec.FireAt.Sub(r.Now))
	n.sweep(t, &r, r.Step)
	t.Fatal("未命中登记或到期断点")
}
