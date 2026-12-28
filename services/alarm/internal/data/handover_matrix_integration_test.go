//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

// TestHandoverMatrix 按实际领取、持久化和重投顺序验证跨修订交接。
func TestHandoverMatrix(t *testing.T) {
	pg, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	t.Run("raise_clear", func(t *testing.T) { runReverseHandover(t, pg, biz.Raise) })
	t.Run("clear_raise", func(t *testing.T) { runReverseHandover(t, pg, biz.Clear) })
	t.Run("quiet_clear", func(t *testing.T) { matrixQuietClear(t, pg) })
	t.Run("conflicting_fence", func(t *testing.T) { matrixConflicts(t, pg) })
	t.Run("member_left", func(t *testing.T) { matrixRetired(t, pg, false) })
	t.Run("grant_revoked", func(t *testing.T) { matrixRetired(t, pg, true) })
	t.Run("missing_fence", func(t *testing.T) { matrixMissingFence(t, pg) })
}

// 清单封存后缺少已有游标的键，不能把该键当作新设备。
func matrixMissingFence(t *testing.T, pg *pkgtest.Postgres) {
	f, _ := setup(t, pg)
	q := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	existing := f.Apply(t, f.Signal(q, 1, biz.Raise))
	f.Drain(t)
	newer := matrixStart(t, f, q)
	err := f.Engine.Process(t.Context(), matrixClaim(t, f, biz.HandoffSync))
	testutil.OK(t, err)
	err = f.Engine.Process(t.Context(), matrixClaim(t, f, biz.HandoffSync))
	require.ErrorIs(t, err, biz.ErrHistory)
	r := f.Signal(newer, 1, biz.Clear)
	result := f.Apply(t, r)
	require.Equal(t, biz.Buffered, result.Outcome)
	f.Clock.Advance(2 * time.Second)
	ready, err := f.Engine.Claim(t.Context())
	testutil.OK(t, err)
	require.Len(t, ready, 2)
	for i := range ready {
		work := ready[i]
		err = f.Engine.Process(t.Context(), work)
		if work.Kind == biz.HandoffSync {
			require.ErrorIs(t, err, biz.ErrHistory)
		} else {
			require.Equal(t, biz.Gap, work.Kind)
			require.ErrorIs(t, err, biz.ErrUnavailable)
		}
	}
	pending, err := f.Engine.SignalResult(t.Context(), r.TenantID, r.ActionID)
	testutil.OK(t, err)
	require.Equal(t, biz.Buffered, pending.Outcome)
	a, err := f.Engine.Alarm(f.Context(t), f.Command(existing.AlarmID, "alarm", "read"))
	testutil.OK(t, err)
	require.Equal(t, biz.Firing, a.State)
}

func matrixStart(t *testing.T, f *testutil.Fixture, q biz.Resource) biz.Resource {
	t.Helper()
	publication := biz.Publication{Kind: biz.Policy, Expected: q.Revision}
	p, err := f.Engine.Publish(f.Context(t), f.Command(q.ID, "policy", "published"), publication)
	testutil.OK(t, err)
	require.Equal(t, q.Active+1, p.Desired)
	testutil.OK(t, f.Engine.Process(t.Context(), matrixClaim(t, f, biz.Sync)))
	p.Active = p.Desired
	return p
}

func matrixClaim(t *testing.T, f *testutil.Fixture, kind string) biz.Work {
	t.Helper()
	rows, err := f.Engine.Claim(t.Context())
	testutil.OK(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, kind, rows[0].Kind)
	return rows[0]
}

// 第一页恰满 500 条。目标 A 是唯一的末页项，首个末页响应丢失后只能用原令牌再次读取。
const matrixToken = "frozen-after-500"

type matrixPeer struct {
	*testutil.Fixture
	t        *testing.T
	old      biz.Recovery
	epoch    string
	tokens   []string
	lookups  int
	verified []string
}

// Fences 只允许读取 r 封存的 q 清单。
func (m *matrixPeer) Fences(_ context.Context, v biz.Release) (biz.FencePage, error) {
	t, s := m.t, m.old.Signal
	require.Equal(t, s.PolicyID, v.ResourceID)
	require.Equal(t, s.TenantID, v.TenantID)
	require.Equal(t, s.PolicyRevision, v.Previous)
	require.Equal(t, v.Previous+1, v.Revision)
	m.tokens = append(m.tokens, v.PageToken)
	page := biz.FencePage{Previous: v.Previous}
	switch len(m.tokens) {
	case 1:
		require.Empty(t, v.PageToken)
		page.Token = matrixToken
		for range 500 {
			obj := biz.Object{ProductID: m.Product, DeviceID: idgen.NewString()}
			page.Fences = append(page.Fences, biz.Fence{Compatible: true, Object: obj, StateEpoch: idgen.NewString()})
		}
	case 2:
		require.Equal(t, matrixToken, v.PageToken)
		return biz.FencePage{}, biz.ErrUnavailable
	default:
		require.Equal(t, matrixToken, v.PageToken)
		page.Fences = []biz.Fence{{Object: s.Object, Final: s.Sequence, Compatible: true, StateEpoch: m.epoch}}
	}
	return page, nil
}

// Recover 查证原始 q 末号，不依赖入站重投，也不按当前 r 重算。
func (m *matrixPeer) Recover(_ context.Context, tenant string, ref biz.Signal) (biz.Recovery, error) {
	t, s := m.t, m.old.Signal
	require.Equal(t, s.TenantID, tenant)
	require.Equal(t, s.TenantID, ref.TenantID)
	require.Equal(t, s.PolicyID, ref.PolicyID)
	require.Equal(t, s.PolicyRevision, ref.PolicyRevision)
	require.Equal(t, s.Object, ref.Object)
	require.Equal(t, s.Sequence, ref.Sequence)
	require.Empty(t, ref.ActionID)
	m.lookups++
	return m.old, nil
}

// Members 保留交接前后原动作的成员段核实证据。
func (m *matrixPeer) Members(ctx context.Context, tenant, policy string, rev int64, refs []biz.Member) ([]bool, error) {
	for _, item := range refs {
		if item.ActionID != "" {
			require.Equal(m.t, m.Device, item.DeviceID)
			require.Equal(m.t, m.Segment, item.SegmentID)
			require.Positive(m.t, item.Revision)
			m.verified = append(m.verified, item.ActionID)
		}
	}
	return m.Fixture.Members(ctx, tenant, policy, rev, refs)
}

type matrixCase struct {
	*matrixPeer
	repo           *data.Repository
	start          time.Time
	initial        string
	oldCmd, newCmd biz.Command
	next           biz.Signal
}

func runReverseHandover(t *testing.T, pg *pkgtest.Postgres, last biz.SignalKind) {
	f, r := setup(t, pg)
	m := &matrixCase{
		matrixPeer: &matrixPeer{Fixture: f, t: t, epoch: idgen.NewString()},
		repo:       r, start: f.Clock.Now(),
	}
	d := f.Definition()
	d.Spec.DeviceIDs = nil
	q := f.Publish(t, f.Create(t, biz.Policy, d))
	// q 已提交且消费前六个动作。第一轮无活动实例，第二轮末次超限已被操作员确认。
	for i := int64(1); i <= 6; i++ {
		if i == 6 && last == biz.Clear {
			m.initial = f.Apply(t, f.Signal(q, i, biz.Raise)).AlarmID
			require.NotEmpty(t, m.initial)
		} else {
			result := f.Apply(t, f.Signal(q, i, biz.Clear))
			require.Equal(t, "NO_ACTIVE", result.Reason)
		}
	}
	f.Drain(t)
	if m.initial != "" {
		f.Clock.Advance(2 * time.Second)
		m.ack(m.initial)
	}
	f.Clock.Advance(m.start.Add(299 * time.Second).Sub(f.Clock.Now()))
	f.Drain(t)
	s := f.Signal(q, 7, last)
	m.oldCmd = f.Command(s.ActionID, "signal", "applied")
	m.old = biz.Recovery{Signal: s, RequestID: m.oldCmd.RequestID}
	f.Engine.Peers = m.matrixPeer
	f.Clock.Advance(time.Second)
	f.Drain(t)
	newer := matrixStart(t, f, q)
	next := biz.Clear
	if last == biz.Clear {
		next = biz.Raise
	}
	m.next = f.Signal(newer, 1, next)
	m.newCmd = f.Command(m.next.ActionID, "signal", "applied")
	m.interrupt()
	m.resume()
	m.verify()
}

func (m *matrixCase) ack(id string) {
	t := m.t
	c := m.Command(id, "alarm", "acknowledged")
	a, err := m.Engine.Handle(m.Context(t), c, biz.Operation{Kind: biz.Accepted, Expected: 1}, "")
	testutil.OK(t, err)
	require.Equal(t, biz.Acknowledged, a.State)
}

func (m *matrixCase) interrupt() {
	t, ctx := m.t, m.t.Context()
	got, err := m.Engine.Apply(m.Context(t), m.newCmd, m.next)
	testutil.OK(t, err)
	require.Equal(t, biz.Buffered, got.Outcome)
	require.Zero(t, got.CurrentSeq)
	require.Empty(t, got.AlarmID)
	testutil.OK(t, m.Engine.Process(ctx, matrixClaim(t, m.Fixture, biz.HandoffSync)))
	lost := matrixClaim(t, m.Fixture, biz.HandoffSync)
	require.ErrorIs(t, m.Engine.Process(ctx, lost), biz.ErrUnavailable)
	m.checkPage(500, false)
	require.Zero(t, m.lookups)
	_, err = m.Engine.SignalResult(ctx, m.User.TenantID, m.old.Signal.ActionID)
	require.ErrorIs(t, err, biz.ErrNotFound)
	// 从已提交页重新接管，先让新版缺口任务在没有上界时尝试一次，不能越过旧版。
	m.Clock.Advance(2 * time.Second)
	other := *m.Engine
	m.Engine = &other
	ready := m.claimPair()
	require.ErrorIs(t, m.Engine.Process(ctx, ready[biz.Gap]), biz.ErrUnavailable)
	retry := ready[biz.HandoffSync]
	require.Equal(t, lost.ID, retry.ID)
	require.Greater(t, retry.Generation, lost.Generation)
	require.NotEmpty(t, retry.LastReason)
	m.checkPage(500, false)
	require.Equal(t, biz.Buffered, m.result(m.next).Outcome)
	testutil.OK(t, m.Engine.Process(ctx, retry))
	m.checkPage(501, true)
	require.Equal(t, []string{"", matrixToken, matrixToken}, m.tokens)
	require.Zero(t, m.lookups)
}

func (m *matrixCase) checkPage(count int64, sealed bool) {
	t := m.t
	err := m.repo.InTx(t.Context(), m.User.TenantID, func(ctx context.Context) error {
		v, err := m.repo.Release(ctx, biz.Policy, m.next.PolicyID, m.next.PolicyRevision)
		if err != nil {
			return err
		}
		require.Equal(t, biz.Handover, v.Status)
		require.Equal(t, sealed, v.Sealed)
		if sealed {
			require.Empty(t, v.PageToken)
		} else {
			require.Equal(t, matrixToken, v.PageToken)
		}
		var n int64
		q := m.repo.App.Conn(ctx).Table("alarm_signal_fence")
		err = q.Where("tenant_id=? AND policy_id=? AND next_revision=?", v.TenantID, v.ResourceID, v.Revision).Count(&n).Error
		require.Equal(t, count, n)
		return err
	})
	testutil.OK(t, err)
}

func (m *matrixCase) claimPair() map[string]biz.Work {
	rows, err := m.Engine.Claim(m.t.Context())
	testutil.OK(m.t, err)
	require.Len(m.t, rows, 2)
	ready := map[string]biz.Work{rows[0].Kind: rows[0], rows[1].Kind: rows[1]}
	require.Contains(m.t, ready, biz.Gap)
	require.Contains(m.t, ready, biz.HandoffSync)
	return ready
}

func (m *matrixCase) result(s biz.Signal) biz.Result {
	res, err := m.Engine.SignalResult(m.t.Context(), s.TenantID, s.ActionID)
	testutil.OK(m.t, err)
	return res
}

func (m *matrixCase) resume() {
	t, ctx := m.t, m.t.Context()
	ready := m.claimPair()
	testutil.OK(t, m.Engine.Process(ctx, ready[biz.HandoffSync]))
	m.checkPage(501, true)
	require.Equal(t, biz.Buffered, m.result(m.next).Outcome)
	testutil.OK(t, m.Engine.Process(ctx, ready[biz.Gap]))
	require.Equal(t, 1, m.lookups)
	require.Contains(t, m.verified, m.old.Signal.ActionID)
	old := m.result(m.old.Signal)
	require.Equal(t, biz.Applied, old.Outcome)
	require.Equal(t, int64(7), old.CurrentSeq)
	require.Equal(t, biz.Buffered, m.result(m.next).Outcome)
	// q 恢复后才到达迟发的同一份 RPC；原始动作已生效，不得产生第二份清除或开单。
	replay, err := m.Engine.Apply(m.Context(t), m.oldCmd, m.old.Signal)
	testutil.OK(t, err)
	require.True(t, replay.Duplicate)
	require.Equal(t, old.AlarmID, replay.AlarmID)
	m.Drain(t)
	m.Clock.Advance(time.Second)
	if m.initial == "" {
		m.ack(old.AlarmID)
	} else {
		require.Equal(t, m.initial, old.AlarmID)
	}
	m.Clock.Advance(time.Second)
	m.Drain(t)
	require.Equal(t, biz.Applied, m.result(m.next).Outcome)
	newReplay, err := m.Engine.Apply(m.Context(t), m.newCmd, m.next)
	testutil.OK(t, err)
	require.True(t, newReplay.Duplicate)
	require.Equal(t, biz.Buffered, newReplay.Outcome)
	p, err := m.Engine.GetConfig(m.Context(t), m.Command(m.next.PolicyID, "policy", "read"), biz.Policy)
	testutil.OK(t, err)
	require.Equal(t, m.next.PolicyRevision, p.Active)
	require.Equal(t, biz.Active, p.Status)
	m.Clock.Advance(time.Second)
}

func (m *matrixCase) verify() {
	t := m.t
	ctx := m.Context(t)
	a, b := m.result(m.old.Signal), m.result(m.next)
	require.Equal(t, int64(1), b.CurrentSeq)
	want := biz.Summary{Instances: 1, Hits: 1, Acknowledged: 1, Cleared: 1, Automatic: 1, AckSumMS: 1000, ClearSumMS: 2000}
	if m.initial == "" {
		require.Equal(t, a.AlarmID, b.AlarmID)
	} else {
		require.NotEqual(t, a.AlarmID, b.AlarmID)
		want.Instances, want.Hits, want.Active = 2, 2, 1
		want.AckSumMS, want.ClearSumMS = 2000, 302000
	}
	c := m.Command(a.AlarmID, "alarm", "read")
	resolved, err := m.Engine.Alarm(ctx, c)
	testutil.OK(t, err)
	require.Equal(t, biz.Cleared, resolved.State)
	require.Equal(t, "AUTO", resolved.ClearMode)
	require.Equal(t, int64(1), resolved.HitCount)
	require.Equal(t, int64(1), resolved.OpeningRevision)
	require.Equal(t, int64(3), resolved.Revision)
	require.Equal(t, want.AckSumMS, resolved.AcknowledgedAt.Sub(resolved.RaisedAt).Milliseconds())
	require.Equal(t, want.ClearSumMS, resolved.ClearedAt.Sub(resolved.RaisedAt).Milliseconds())
	if m.initial == "" {
		require.Equal(t, m.next.ActionID, resolved.LastActionID)
		require.Equal(t, m.next.PolicyRevision, resolved.LastSignalRevision)
	} else {
		require.Equal(t, m.old.Signal.ActionID, resolved.LastActionID)
		require.Equal(t, m.old.Signal.PolicyRevision, resolved.LastSignalRevision)
		active, err := m.Engine.Alarm(ctx, m.Command(b.AlarmID, "alarm", "read"))
		testutil.OK(t, err)
		require.Equal(t, biz.Firing, active.State)
		require.Equal(t, m.next.ActionID, active.OriginActionID)
		require.Equal(t, m.next.PolicyRevision, active.OpeningRevision)
		require.Equal(t, resolved.KeyID, active.KeyID)
		require.True(t, active.RaisedAt.After(resolved.ClearedAt))
	}
	stats, err := m.Engine.Statistics(ctx, c, biz.Query{Start: m.start, End: m.Clock.Now(), GroupBy: "POLICY"})
	testutil.OK(t, err)
	want.Key = "ALL"
	require.Equal(t, want, stats.Total)
	m.evidence()
	m.transitions()
	m.countActions()
	t.Logf("policy=%s q=%s/%s/7 r=%s/%s/1 epoch=%s pages=500+1 lookups=%d mtta_ms=%d mttr_ms=%d",
		m.next.PolicyID, m.old.Signal.ActionID, a.Reason, m.next.ActionID, b.Reason, m.epoch, m.lookups,
		stats.Total.AckSumMS, stats.Total.ClearSumMS)
}
