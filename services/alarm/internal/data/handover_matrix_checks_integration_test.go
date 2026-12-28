//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

// 核查动作存根、跨代活动键、游标、原始信号及封存上界，确保接管后只推进各自的连续前缀。
func (m *matrixCase) evidence() {
	t := m.t
	require.Equal(t, 1, m.lookups)
	require.Contains(t, m.verified, m.next.ActionID)
	require.Equal(t, []string{"", matrixToken, matrixToken}, m.tokens)
	err := m.repo.InTx(t.Context(), m.User.TenantID, func(ctx context.Context) error {
		var key string
		for _, action := range []*biz.Signal{&m.old.Signal, &m.next} {
			stored, err := m.repo.Signal(ctx, action.ActionID)
			if err != nil {
				return err
			}
			require.Equal(t, biz.Applied, stored.Result.Outcome)
			digest, err := biz.Digest(*action)
			if err != nil {
				return err
			}
			require.Equal(t, digest, stored.Digest)
			check, err := biz.Digest(stored.Signal)
			if err != nil {
				return err
			}
			require.Equal(t, digest, check)
			pos, err := m.repo.CursorNext(ctx, stored.CursorID)
			if err != nil {
				return err
			}
			require.Equal(t, action.Sequence+1, pos.Cursor.Next)
			require.Equal(t, action.PolicyRevision, pos.Cursor.Revision)
			require.False(t, pos.Waiting)
			require.False(t, pos.Cursor.Review)
			if action == &m.old.Signal {
				key = pos.Key.ID
				require.Equal(t, m.old.RequestID, stored.RequestID)
				require.NotNil(t, pos.Fence)
				require.True(t, pos.Fence.Done)
				require.True(t, pos.Fence.Compatible)
				require.Equal(t, m.epoch, pos.Fence.StateEpoch)
				require.Equal(t, int64(7), pos.Fence.Final)
				require.Equal(t, m.next.PolicyRevision, pos.Fence.Next)
			} else {
				require.Equal(t, key, pos.Key.ID)
				require.Equal(t, m.newCmd.RequestID, stored.RequestID)
				require.Nil(t, pos.Fence)
			}
		}
		return nil
	})
	testutil.OK(t, err)
}

// 按变更流的真实连续号检查每一条可联动的动作，确认不会凭补查结果重复派发。
func (m *matrixCase) transitions() {
	t := m.t
	events, err := m.Engine.InstanceChanges(t.Context(), m.User.TenantID, biz.ChangeWindow{})
	testutil.OK(t, err)
	want := []string{biz.Raised, biz.Accepted, biz.Resolved}
	if m.initial != "" {
		want = append(want, biz.Raised)
	}
	require.Equal(t, int64(1), events.Earliest)
	require.Equal(t, int64(len(want)), events.Last)
	require.Equal(t, events.Last, events.Through)
	require.Len(t, events.Events, len(want))
	for i, body := range events.Events {
		event := new(eventv1.DomainEvent)
		require.NoError(t, proto.Unmarshal(body, event))
		require.Equal(t, m.User.TenantID, event.GetTenantId())
		change := new(alarmv1.InstanceChanged)
		require.NoError(t, event.GetPayload().UnmarshalTo(change))
		require.Equal(t, int64(i+1), change.GetAlarmChangeSeq())
		require.Equal(t, want[i], change.GetChange())
		require.Equal(t, m.next.PolicyID, change.GetPolicyId())
		if i == len(want)-1 {
			m.identify(change, m.next)
		} else if i == 0 && m.initial == "" || i == 2 && m.initial != "" {
			m.identify(change, m.old.Signal)
		}
	}
}

func (m *matrixCase) identify(change *alarmv1.InstanceChanged, s biz.Signal) {
	result := m.result(s)
	require.Equal(m.t, s.ActionID, change.GetActionId())
	require.Equal(m.t, s.PolicyRevision, change.GetPolicyRevision())
	require.Equal(m.t, s.Cause.Mid, change.GetMid())
	require.Equal(m.t, s.Cause.RootMid, change.GetRootMid())
	require.Equal(m.t, result.AlarmID, change.GetAlarmId())
	require.Equal(m.t, result.Revision, change.GetRevision())
}

// 核对补查审计和原始动作流水。用不同请求号再投同一动作，业务终态必须稳定。
func (m *matrixCase) countActions() {
	t := m.t
	seen := make([]string, 0, 2)
	for _, rec := range auditEvents(t, m.repo, m.User.TenantID, "signal", "reconcile") {
		seen = append(seen, rec.GetResourceName())
	}
	require.ElementsMatch(t, []string{"alarmSignals/" + m.old.Signal.ActionID, "alarmSignals/" + m.next.ActionID}, seen)
	for _, s := range []*biz.Signal{&m.old.Signal, &m.next} {
		result := m.result(*s)
		dup, err := m.Engine.Apply(m.Context(t), m.Command(s.ActionID, "signal", "applied"), *s)
		testutil.OK(t, err)
		require.True(t, dup.Duplicate)
		dup.Duplicate = false
		require.Equal(t, result, dup)
		c := m.Command(result.AlarmID, "alarm", "read")
		q := biz.Query{AlarmID: result.AlarmID, Start: m.start, End: m.Clock.Now(), ActionID: s.ActionID}
		records, err := m.Engine.History(m.Context(t), c, q, biz.RecordCursor{}, 100)
		testutil.OK(t, err)
		journaled := 0
		for i := range records {
			entry := &records[i]
			require.Equal(t, s.ActionID, entry.ActionID)
			if entry.Change == "NOTIFICATION" {
				require.NotEmpty(t, entry.NotificationID)
				continue
			}
			journaled++
			require.Equal(t, result.Reason, entry.Change)
			require.Equal(t, s.PolicyRevision, entry.PolicyRevision)
			require.Equal(t, s.BindingID, entry.BindingID)
			require.Equal(t, s.VersionID, entry.VersionID)
			require.Equal(t, s.Cause, entry.Cause)
		}
		require.Equal(t, 1, journaled)
	}
}

// 同一页中的尾号倒退、重复键尾号不一致或状态代不一致均须整页回滚。
func matrixConflicts(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	q := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	initial := f.Signal(q, 1, biz.Raise)
	opened := f.Apply(t, initial)
	f.Drain(t)
	newer := matrixStart(t, f, q)
	base := biz.Fence{Object: initial.Object, StateEpoch: idgen.NewString(), Compatible: true, Final: 1}
	rewind, different, epoch := base, base, base
	rewind.Final = 0
	different.Final = 2
	epoch.StateEpoch = idgen.NewString()
	for _, page := range [][]biz.Fence{{rewind}, {base, different}, {base, epoch}} {
		f.FencesList = page
		w := matrixClaim(t, f, biz.HandoffSync)
		require.ErrorIs(t, f.Engine.Process(t.Context(), w), biz.ErrSignal)
		err := r.InTx(t.Context(), q.TenantID, func(ctx context.Context) error {
			item, err := r.Incident(ctx, opened.AlarmID, biz.Unlocked)
			if err != nil {
				return err
			}
			fence, err := r.Fence(ctx, item.KeyID, q.Active)
			require.Nil(t, fence)
			return err
		})
		testutil.OK(t, err)
		f.Clock.Advance(2 * time.Second)
	}
	require.Equal(t, biz.Buffered, f.Apply(t, f.Signal(newer, 1, biz.Clear)).Outcome)
	a, err := f.Engine.Alarm(f.Context(t), f.Command(opened.AlarmID, "alarm", "read"))
	testutil.OK(t, err)
	require.Equal(t, biz.Firing, a.State)
}

// 明确离组时按不兼容上界封存。兼容后失权时只接受原始调度端的取消证明，不能把授权失败推断为清除。
func matrixRetired(t *testing.T, pg *pkgtest.Postgres, revoked bool) {
	f, r := setup(t, pg)
	q := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	initial := f.Signal(q, 1, biz.Raise)
	opened := f.Apply(t, initial)
	f.Drain(t)
	old := f.Signal(q, 2, biz.Clear)
	f.FencesList = []biz.Fence{{Object: old.Object, StateEpoch: idgen.NewString(), Compatible: revoked, Final: 2}}
	matrixStart(t, f, q)
	held := f.Apply(t, old)
	require.Equal(t, biz.Buffered, held.Outcome)
	reason := "INCOMPATIBLE"
	if revoked {
		f.Revoked = true
		matrixAwaitCancellation(t, f, old)
		original := f.Signals[2]
		original.Skipped = true
		f.Signals[2] = original
		reason = "CANCELED_AT_SOURCE"
	}
	f.Drain(t)
	f.Clock.Advance(2 * time.Second)
	f.Drain(t)
	result, err := f.Engine.SignalResult(t.Context(), old.TenantID, old.ActionID)
	testutil.OK(t, err)
	require.Equal(t, biz.Skipped, result.Outcome)
	require.Equal(t, reason, result.Reason)
	f.Revoked = false
	f.Segment = idgen.NewString()
	retry := f.Apply(t, old)
	require.True(t, retry.Duplicate)
	require.Equal(t, biz.Skipped, retry.Outcome)
	c := f.Command(opened.AlarmID, "alarm", "read")
	a, err := f.Engine.Alarm(f.Context(t), c)
	testutil.OK(t, err)
	require.Equal(t, biz.Firing, a.State)
	require.True(t, a.ReviewRequired)
	require.True(t, a.ClearedAt.IsZero())
	require.Equal(t, initial.ActionID, a.LastActionID)
	require.Len(t, notices(t, f, r), 1)
}

// 首次回查时旧授权已经断代，但原动作没有终态证明。必须保留缺口与旧实例，下一次才核验取消。
func matrixAwaitCancellation(t *testing.T, f *testutil.Fixture, s biz.Signal) {
	t.Helper()
	ctx := t.Context()
	testutil.OK(t, f.Engine.Process(ctx, matrixClaim(t, f, biz.HandoffSync)))
	rows, err := f.Engine.Claim(ctx)
	testutil.OK(t, err)
	require.Len(t, rows, 2)
	for i := range rows {
		work := rows[i]
		if work.Kind == biz.Gap {
			require.ErrorIs(t, f.Engine.Process(ctx, work), biz.ErrUnavailable)
		} else {
			require.Equal(t, biz.HandoffSync, work.Kind)
			testutil.OK(t, f.Engine.Process(ctx, work))
		}
	}
	held, err := f.Engine.SignalResult(ctx, s.TenantID, s.ActionID)
	testutil.OK(t, err)
	require.Equal(t, biz.Buffered, held.Outcome)
	f.Clock.Advance(2 * time.Second)
}

// 新版无后继信号时，交接本身也须主动读取 q 的清除。旧领取者持有的页即使先回来，也不能越代提交。
func matrixQuietClear(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	q := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	opened := f.Apply(t, f.Signal(q, 1, biz.Raise))
	f.Drain(t)
	f.Clock.Advance(time.Second)
	old := f.Signal(q, 2, biz.Clear)
	command := f.Command(old.ActionID, "signal", "applied")
	f.Signals[old.Sequence] = biz.Recovery{Signal: old, RequestID: command.RequestID}
	f.FencesList = []biz.Fence{{Final: 2, Compatible: true, Object: old.Object, StateEpoch: idgen.NewString()}}
	newer := matrixStart(t, f, q)
	stale := matrixClaim(t, f, biz.HandoffSync)
	f.Clock.Advance(f.Engine.Config.Lease)
	owner := matrixClaim(t, f, biz.HandoffSync)
	require.Equal(t, stale.ID, owner.ID)
	require.Greater(t, owner.Generation, stale.Generation)
	testutil.OK(t, f.Engine.Process(t.Context(), stale))
	err := r.InTx(t.Context(), q.TenantID, func(ctx context.Context) error {
		release, err := r.Release(ctx, biz.Policy, q.ID, newer.Active)
		require.False(t, release.Sealed)
		return err
	})
	testutil.OK(t, err)
	testutil.OK(t, f.Engine.Process(t.Context(), owner))
	f.Drain(t)
	f.Clock.Advance(2 * time.Second)
	f.Drain(t)
	v, err := f.Engine.SignalResult(t.Context(), q.TenantID, old.ActionID)
	testutil.OK(t, err)
	require.Equal(t, biz.Applied, v.Outcome)
	require.Equal(t, opened.AlarmID, v.AlarmID)
	incident, err := f.Engine.Alarm(f.Context(t), f.Command(v.AlarmID, "alarm", "read"))
	testutil.OK(t, err)
	require.Equal(t, biz.Cleared, incident.State)
	require.Equal(t, "AUTO", incident.ClearMode)
	require.Equal(t, old.ActionID, incident.LastActionID)
	require.True(t, incident.AcknowledgedAt.IsZero())
	query := biz.Query{Start: incident.RaisedAt, End: f.Clock.Now(), GroupBy: "POLICY"}
	stats, err := f.Engine.Statistics(f.Context(t), f.Command(v.AlarmID, "alarm", "read"), query)
	testutil.OK(t, err)
	require.Zero(t, stats.Total.Acknowledged)
	require.Zero(t, stats.Total.AckSumMS)
	require.Equal(t, int64(1), stats.Total.Cleared)
	require.Equal(t, int64(1), stats.Total.Automatic)
	require.Equal(t, (time.Second + f.Engine.Config.Lease).Milliseconds(), stats.Total.ClearSumMS)
	changes, err := f.Engine.InstanceChanges(t.Context(), q.TenantID, biz.ChangeWindow{})
	testutil.OK(t, err)
	require.Len(t, changes.Events, 2)
	require.Len(t, auditEvents(t, r, q.TenantID, "signal", "reconcile"), 1)
}
