package workflow

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

type history struct {
	*testStore
	in        Input
	check     AlarmCheck
	page      AlarmPage
	boundary  *int64
	committed bool
	blocked   bool
}

func (s *history) AcceptChange(_ context.Context, in Input) error          { s.in = in; return nil }
func (s *history) NextChange(context.Context, string) (Input, bool, error) { return s.in, true, nil }

func (s *history) AlarmStarted(context.Context, string) (bool, error) { return s.check.Started, nil }

func (s *history) ClaimAlarmCheck(context.Context, string) (AlarmCheck, bool, error) {
	return s.check, true, nil
}

func (s *history) StartAlarm(_ context.Context, _ string, boundary int64) error {
	s.boundary = &boundary
	return nil
}

func (s *history) BlockAlarm(context.Context, string, AlarmPage) (bool, error) {
	fresh := !s.blocked
	s.blocked = true
	return fresh, nil
}

func (s *history) SaveAlarmPage(context.Context, string, AlarmPage) error {
	s.committed = true
	return nil
}
func (s *history) Page(context.Context, string, int64) (AlarmPage, error) { return s.page, nil }

func TestContiguousChange(t *testing.T) {
	h := fresh(t)
	h.count = 0
	ctx := t.Context()
	tenant := h.b.TenantID
	s := &history{testStore: h.s, check: AlarmCheck{After: 4, Started: true}}
	h.e.Store = s
	h.e.Changes = s
	in := h.input(re.Alarm)
	require.Error(t, h.e.AcceptChange(ctx, in))
	in.AlarmID = id()
	in.Envelope.Revision = 2
	in.AlarmSeq = 5
	require.NoError(t, h.e.AcceptChange(ctx, in))
	ok, err := h.e.TickChange(ctx, tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 1, h.s.commits)
	s.page = AlarmPage{Last: 7, Through: 7, Earliest: 1, Changes: []Input{in}}
	ok, err = h.e.TickAlarmCheck(ctx, tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, s.committed)
	s.committed = false
	s.page.Changes[0].AlarmSeq = 6
	_, err = h.e.TickAlarmCheck(ctx, tenant)
	require.Error(t, err)
	require.False(t, s.committed)
	s.page.Changes = nil
	_, err = h.e.TickAlarmCheck(ctx, tenant)
	require.Error(t, err)
	require.False(t, s.committed)
}

func TestAlarmBoundary(t *testing.T) {
	h := fresh(t)
	s := &history{testStore: h.s}
	h.e.Store, h.e.Changes = s, s
	started, err := h.e.AlarmStarted(t.Context(), h.b.TenantID)
	require.NoError(t, err)
	require.False(t, started)
	// 首次启用时即使前段历史已清理，也从权威末号开始。
	for _, page := range []AlarmPage{{Earliest: 1}, {Earliest: 4, Last: 9, Through: 9}} {
		s.page, s.boundary = page, nil
		ok, err := h.e.TickAlarmCheck(t.Context(), h.b.TenantID)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, page.Last, *s.boundary)
	}
	s.page, s.boundary = AlarmPage{Earliest: 3, Last: 1}, nil
	_, err = h.e.TickAlarmCheck(t.Context(), h.b.TenantID)
	require.Error(t, err)
	require.Nil(t, s.boundary)
	require.False(t, s.committed || s.blocked)
}

func TestAlarmGap(t *testing.T) {
	for name, page := range map[string]AlarmPage{
		"所需历史已清理": {Earliest: 6, Last: 9, Through: 9},
		"权威序号回退":  {Earliest: 1, Last: 3, Through: 3},
	} {
		t.Run(name, func(t *testing.T) {
			h := fresh(t)
			reg := prometheus.NewRegistry()
			h.e.Metrics = observe.New(reg)
			s := &history{testStore: h.s, check: AlarmCheck{After: 4, Started: true}, page: page}
			h.e.Store, h.e.Changes = s, s
			// 另一副本已经隔离时不重复计数。
			for range 2 {
				ok, err := h.e.TickAlarmCheck(t.Context(), h.b.TenantID)
				require.NoError(t, err)
				require.True(t, ok)
			}
			require.True(t, s.blocked)
			require.False(t, s.committed)
			require.Nil(t, s.boundary)
			require.Equal(t, 1.0, blockedTotal(t, reg, observe.AlarmHistoryGap.String()))
		})
	}
}

func blockedTotal(t *testing.T, reg prometheus.Gatherer, reason string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "iot_rule_catalog_blocked_total" {
			continue
		}
		for _, sample := range family.GetMetric() {
			if sample.GetLabel()[0].GetValue() == reason {
				return sample.GetCounter().GetValue()
			}
		}
	}
	t.Fatalf("缺少阻断原因 %s", reason)
	return 0
}

func TestFeedbackIdentity(t *testing.T) {
	h := fresh(t)
	f := Feedback{
		TenantID: h.b.TenantID, ActionID: id(), MID: id(), Kind: string(re.Notify),
		Result: Result{DownstreamID: id(), Revision: 2}, RouteID: id(), RouteRevision: 1,
	}
	require.NoError(t, h.e.Receive(t.Context(), f))
	require.Equal(t, f.MID, h.s.feedback.MID)
	f.RouteRevision = 0
	require.Error(t, h.e.Receive(t.Context(), f))
}
