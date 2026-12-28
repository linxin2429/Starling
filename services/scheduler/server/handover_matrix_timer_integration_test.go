//go:build integration

package server

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/scheduler/conf"
)

func TestHandoverMatrixTimerBoundaries(t *testing.T) {
	f := environment(t)
	for _, owner := range []string{"rule", "alarm"} {
		f.cfg.Internal.Callers[owner] = []string{conf.PermSchedule, conf.PermCancel}
	}
	a, b := f.start(t, "first"), f.start(t, "second")
	for _, tc := range []struct{ owner, kind string }{
		{"rule", "wait"}, {"rule", "delay"}, {"alarm", "escalation"}, {"alarm", "storm"},
	} {
		t.Run("timer."+tc.owner+"."+tc.kind, func(t *testing.T) {
			m := timerMatrix{f: f, owner: tc.owner, specs: matrixTimerSpecs(tc.kind)}
			// 每个边界只发一批。重叠前缀模拟未收到登记回包后换副本重试。
			m.schedule(t, a, 501)
			m.schedule(t, a, 1)
			m.schedule(t, b, 8)
			m.cancel(t, b, 1)
			// 取消后迟到的同代登记不能复活第一项，其余已登记项沿用原 fire_id。
			m.schedule(t, a, 500)
			m.cancel(t, b, 501)
			m.cancel(t, a, 8)
			m.cancel(t, b, 500)
		})
	}
}

type timerMatrix struct {
	f        *fixture
	owner    string
	specs    []*schedulerv1.TimerSpec
	fireIDs  []string
	canceled int
}

func matrixTimerSpecs(kind string) []*schedulerv1.TimerSpec {
	tenant := idgen.NewString()
	fire := clock.Real().Now().UTC().Add(time.Hour).Truncate(time.Millisecond)
	keys := make([]string, 501)
	for i := range keys {
		keys[i] = idgen.NewString()
	}
	// 逆序发送，逐项不同的版本可以暴露按加锁顺序返回结果的问题。
	slices.Sort(keys)
	slices.Reverse(keys)
	specs := make([]*schedulerv1.TimerSpec, len(keys))
	for i, key := range keys {
		specs[i] = &schedulerv1.TimerSpec{
			TenantId: tenant, Kind: kind, Key: key, Version: int64(i + 1), Payload: []byte(key),
			FireTime: timestamppb.New(fire.Add(time.Duration(i) * time.Millisecond)),
		}
	}
	return specs
}

func (m *timerMatrix) schedule(t *testing.T, r *replica, n int) {
	t.Helper()
	ctx := m.f.signed(t, m.owner, principal.TypeService)
	res, err := r.client.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: m.specs[:n]})
	if n == 501 {
		require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		require.Contains(t, errorx.From(err).Metadata(), "field.timers")
		m.checkRows(t)
		return
	}
	require.NoError(t, err)
	require.Len(t, res.GetResults(), n)
	seen := make(map[string]bool, n)
	for _, id := range m.fireIDs {
		seen[id] = true
	}
	for i, item := range res.GetResults() {
		require.Equal(t, m.specs[i].GetVersion(), item.GetCurrentVersion(), "登记项 %d", i)
		switch {
		case i < m.canceled:
			require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_SUPERSEDED, item.GetOutcome())
			require.Empty(t, item.GetFireId())
		case i < len(m.fireIDs):
			require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_UNCHANGED, item.GetOutcome())
			require.Equal(t, m.fireIDs[i], item.GetFireId())
		default:
			require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_CREATED, item.GetOutcome())
			id, err := idgen.Parse(item.GetFireId())
			require.NoError(t, err)
			require.EqualValues(t, 7, id.Version())
			require.False(t, seen[item.GetFireId()], "新登记项 %d 复用了旧 fire_id", i)
			seen[item.GetFireId()] = true
			m.fireIDs = append(m.fireIDs, item.GetFireId())
		}
	}
	m.checkRows(t)
}

func (m *timerMatrix) cancel(t *testing.T, r *replica, n int) {
	t.Helper()
	refs := make([]*schedulerv1.TimerRef, n)
	for i, s := range m.specs[:n] {
		refs[i] = &schedulerv1.TimerRef{
			TenantId: s.GetTenantId(), Kind: s.GetKind(), Key: s.GetKey(), MaxVersion: new(s.GetVersion()),
		}
	}
	// 第八项先收到旧代的取消，应保持可用，直至最后一批按当前代取消。
	through := n
	if n == 8 {
		through--
		refs[through].MaxVersion = new(refs[through].GetMaxVersion() - 1)
	}
	ctx := m.f.signed(t, m.owner, principal.TypeService)
	res, err := r.client.CancelTimers(ctx, &schedulerv1.CancelTimersRequest{Timers: refs})
	if n == 501 {
		require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		require.Contains(t, errorx.From(err).Metadata(), "field.timers")
		m.checkRows(t)
		return
	}
	require.NoError(t, err)
	require.Len(t, res.GetResults(), n)
	for i, item := range res.GetResults() {
		expected := schedulerv1.CancelResult_OUTCOME_CANCELED
		if i < m.canceled {
			expected = schedulerv1.CancelResult_OUTCOME_NOT_FOUND
		} else if i >= through {
			expected = schedulerv1.CancelResult_OUTCOME_KEPT_NEWER
		}
		require.Equal(t, expected, item.GetOutcome(), "取消项 %d", i)
		require.Equal(t, m.specs[i].GetVersion(), item.GetCurrentVersion(), "取消项 %d", i)
	}
	m.canceled = through
	m.checkRows(t)
}

// 每次回包立即查主库，同时排除越界请求部分提交或多写取消水位。
func (m *timerMatrix) checkRows(t *testing.T) {
	t.Helper()
	first := m.specs[0]
	rows, err := m.f.admin.Query(t.Context(), `SELECT timer_key, version, state, fire_id::text,
		fire_at, scheduled_at IS NOT NULL, ended_at IS NOT NULL, payload FROM timer
		WHERE tenant_id=$1 AND owner=$2 AND kind=$3 ORDER BY version`,
		first.GetTenantId(), m.owner, first.GetKind())
	require.NoError(t, err)
	defer rows.Close()
	i := 0
	for rows.Next() {
		require.Less(t, i, len(m.fireIDs))
		var key, state string
		var version int64
		var id *string
		var fire *time.Time
		var scheduled, ended bool
		var payload []byte
		require.NoError(t, rows.Scan(&key, &version, &state, &id, &fire, &scheduled, &ended, &payload))
		spec := m.specs[i]
		require.Equal(t, spec.GetKey(), key)
		require.Equal(t, spec.GetVersion(), version)
		require.Equal(t, i < m.canceled, ended)
		require.Equal(t, i >= m.canceled, scheduled)
		if i < m.canceled {
			require.Equal(t, "canceled", state)
			require.Nil(t, id)
			require.Nil(t, fire)
			require.Empty(t, payload)
		} else {
			require.Equal(t, "pending", state)
			require.NotNil(t, id)
			require.Equal(t, m.fireIDs[i], *id)
			require.NotNil(t, fire)
			require.Equal(t, spec.GetFireTime().AsTime(), fire.UTC())
			require.Equal(t, spec.GetPayload(), payload)
		}
		i++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, len(m.fireIDs), i)
}
