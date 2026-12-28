//go:build integration

package workflow

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/testutil"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

// TestProjectionCrash 在真实工作流首次产生 RAISE 的 PG 事务提交后截断投影。
// 同一轮仅复用隔离容器，租户、绑定、状态代、来源、动作和进程身份逐次生成。
func TestProjectionCrash(t *testing.T) {
	pools := testkit.Open(t)
	vk, err := testutil.StartValkey(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vk.Terminate()) })
	access := projectionLogin(t, pools.Database, vk)
	for _, point := range []string{projectionBefore, projectionAfter, projectionLate} {
		for attempt := range 3 {
			t.Run(fmt.Sprintf("%s/%d", point, attempt+1), func(t *testing.T) {
				clk := clock.NewFake(clock.Real().Now().UTC().Truncate(time.Millisecond))
				parent := newRig(t, access.store(t, pools, clk), clk)
				session := &projectionRun{rig: parent, access: access, admin: vk.NewClient(t)}
				cfg := session.prepare(t, point)
				child := testutil.StartCrash(t, "TestProjectionCrashChild", point, &cfg)
				observed := session.interrupt(t, child, point)
				session.takeover(t, &observed)
			})
		}
	}
}

type projectionRun struct {
	*rig
	access  projectionAccess
	admin   *redis.Client
	initial wf.Checkpoint
	first   wf.Input
	timer   wf.TimerProof
	key     string
}

func (r *projectionRun) prepare(t *testing.T, point string) projectionChild {
	t.Helper()
	r.device()
	r.compile(t, monitor())
	scheduler := &testScheduler{}
	r.engine.Scheduler = scheduler
	r.first = r.point(12)
	out, err := r.engine.Process(t.Context(), r.first)
	require.NoError(t, err)
	require.Empty(t, out.Executions)
	r.initial = r.checkpoint(t)
	s := &r.initial.Snapshot
	require.EqualValues(t, 1, s.Revision)
	require.False(t, s.Active)
	require.True(t, s.Start.Equal(r.first.Envelope.EventTime))
	require.True(t, s.Watermark.Equal(s.Start))
	r.key = stateKey(s.Key)
	r.tick(t, wf.Register)
	r.timer = scheduler.proof
	require.Equal(t, 10*time.Second, r.timer.FireAt.Sub(s.Start))
	r.clk.Set(r.timer.FireAt)
	require.NoError(t, r.engine.ObserveTimer(t.Context(), r.timer))
	b := &r.cat.b
	return projectionChild{
		Access: r.access, Point: point, Now: r.db.now(), StateKey: r.key, ValidFrom: b.ValidFrom,
		TenantID: r.tenant, RuleID: b.RuleID, ReleaseID: b.ReleaseID, VersionID: b.VersionID,
		Epoch: b.StateEpoch, PolicyID: b.PolicyID, Source: b.Members[0], Grant: b.Grant,
	}
}

type projectionFact struct {
	StateID, ExecutionID, ActionID, RequestID string
	Revision, OutputRevision, SignalSeq       int64
	Watermark, StartedAt                      time.Time
	Digest                                    []byte
	Active                                    bool
}

// 断点处绝不能通过 LoadState 校验，命中旧投影时它本身就会修复。由独立 PG 会话取提交证明。
func (r *projectionRun) fact(t *testing.T) projectionFact {
	t.Helper()
	const q = `SELECT s.id AS state_id,s.state_revision AS revision,s.state_digest AS digest,
 s.started_at,s.watermark,s.active,e.id AS execution_id,e.state_revision AS output_revision,
 a.id AS action_id,a.request_id,g.signal_seq
 FROM rule_state s JOIN rule_execution e ON e.tenant_id=s.tenant_id AND e.state_id=s.id
 JOIN rule_action a ON a.tenant_id=s.tenant_id AND a.execution_id=e.id
 JOIN rule_alarm_signal g ON g.tenant_id=s.tenant_id AND g.action_id=a.id
 WHERE s.tenant_id=? AND s.id=? AND s.state_epoch=? AND e.input_mid=? AND NOT g.skipped`
	var f projectionFact
	require.NoError(t, r.db.transaction(t.Context(), r.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(q, r.tenant, r.initial.ID, r.cat.b.StateEpoch, r.timer.FireID).Scan(&f))
	}))
	require.True(t, f.Active)
	require.Equal(t, r.initial.ID, f.StateID)
	require.NotEmpty(t, f.ExecutionID)
	require.NotEmpty(t, f.ActionID)
	require.NotEmpty(t, f.RequestID)
	require.EqualValues(t, 2, f.OutputRevision)
	require.EqualValues(t, 1, f.SignalSeq)
	return f
}

func (r *projectionRun) projected(t *testing.T, revision int64) []byte {
	t.Helper()
	value, err := r.admin.Get(t.Context(), r.key).Bytes()
	require.NoError(t, err)
	require.Greater(t, len(value), 19)
	require.Equal(t, fmt.Sprintf("%019d", revision), string(value[:19]))
	return value[19:]
}

func (r *projectionRun) committed(t *testing.T, receipt projectionReceipt) projectionFact {
	t.Helper()
	f := r.fact(t)
	require.Equal(t, r.key, receipt.Key)
	require.Equal(t, fmt.Sprintf("%019d", f.Revision), receipt.Revision)
	require.EqualValues(t, 2, f.Revision)
	require.True(t, f.StartedAt.Equal(r.initial.Snapshot.Start))
	require.True(t, f.Watermark.Equal(r.timer.FireAt))
	require.Equal(t, f.Digest, receipt.Digest[:])
	return f
}

func (r *projectionRun) interrupt(t *testing.T, child *testutil.CrashProcess, point string) projectionFact {
	t.Helper()
	var p projectionReceipt
	if point == projectionLate {
		return r.interruptLate(t, child)
	}
	child.Wait(t, &p)
	f := r.committed(t, p)
	child.Kill(t)
	if point == projectionBefore {
		require.EqualValues(t, -1, p.Result)
		old, err := r.initial.Snapshot.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, old, r.projected(t, 1))
	} else {
		require.EqualValues(t, 1, p.Result)
		require.True(t, validDigest(r.projected(t, 2), f.Digest))
	}
	return f
}

func (r *projectionRun) interruptLate(t *testing.T, child *testutil.CrashProcess) projectionFact {
	t.Helper()
	var delayed, done projectionReceipt
	child.Ready(t, &delayed)
	old := r.committed(t, delayed)
	require.EqualValues(t, -1, delayed.Result)
	r.projected(t, 1)
	// 独立副本在旧 CAS 挂起时从 PG 取回已活动事实，开始下一段连续恢复。
	r.clk.Advance(2 * time.Second)
	out, err := r.engine.Process(t.Context(), r.point(2))
	require.NoError(t, err)
	require.Empty(t, out.Executions)
	newer := r.fact(t)
	require.Equal(t, old.ActionID, newer.ActionID)
	require.Equal(t, old.RequestID, newer.RequestID)
	require.Equal(t, old.ExecutionID, newer.ExecutionID)
	require.EqualValues(t, 3, newer.Revision)
	require.True(t, newer.Watermark.After(old.Watermark))
	require.True(t, newer.StartedAt.Equal(r.db.now()))
	current := r.projected(t, 3)
	require.True(t, validDigest(current, newer.Digest))
	child.Resume(t, true)
	child.Wait(t, &done)
	child.Kill(t)
	delayed.Result = 0
	require.Equal(t, delayed, done)
	require.Equal(t, current, r.projected(t, 3))
	return newer
}
