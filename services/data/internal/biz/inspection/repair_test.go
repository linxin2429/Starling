package inspection

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type repairCheck struct {
	*seedStore
	t *testing.T
	r PrefixRepair
}

func (s *repairCheck) CheckRepair(_ context.Context, r PrefixRepair) (RepairPoint, error) {
	require.Equal(s.t, s.r, r)
	return RepairPoint{CutAt: s.b.CutAt}, s.fail("check")
}

func (s *repairCheck) CommitRepair(_ context.Context, r PrefixRepair, p RepairPoint, seeds []Seed) (int, error) {
	require.Equal(s.t, s.r, r)
	require.Equal(s.t, s.b.CutAt, p.CutAt)
	require.Len(s.t, seeds, 1)
	require.Equal(s.t, s.r.DeviceIDs[0], seeds[0].DeviceID)
	require.Equal(s.t, s.current.Items[0].ChangedAt, seeds[0].Prefix.EffectiveAt)
	return 1, s.fail("commit")
}

func (s *repairCheck) CurrentTargets(_ context.Context, a query.Actor, sel query.Selection) (query.TargetPage, error) {
	require.Equal(s.t, s.b.TenantID, a.TenantID)
	require.True(s.t, a.Scope.RequireCurrent)
	require.Equal(s.t, principal.ScopeAll, a.Scope.DataScope)
	require.Equal(s.t, s.r.DeviceIDs, sel.IDs)
	require.False(s.t, sel.Enumerate)
	s.calls = append(s.calls, sel.Connectivity)
	if s.failAt == "page" {
		return query.TargetPage{Next: "next"}, nil
	}
	if sel.Connectivity {
		return s.current, s.fail("strong")
	}
	return s.current, s.fail("read")
}

func newRepairCheck(t *testing.T) *repairCheck {
	t.Helper()
	s := &repairCheck{t: t, seedStore: newSeedStore()}
	s.current = s.pages[""]
	s.current.Next = ""
	d := &s.current.Items[0]
	d.Epoch, d.Rank, d.ChangedAt = 7, 2, s.b.CutAt.Add(-time.Minute)
	s.r = PrefixRepair{
		TenantID: s.b.TenantID, SourceEpoch: s.b.SourceEpoch, CheckpointID: idgen.New(),
		Quiesced: true, DeviceIDs: []uuid.UUID{d.DeviceID},
	}
	return s
}

func TestInspectionRepair(t *testing.T) {
	for _, fail := range []string{"", "check", "read", "strong", "page", "commit", "foreign", "new", "future", "no_quiesce"} {
		t.Run(fail, func(t *testing.T) {
			s := newRepairCheck(t)
			s.failAt = fail
			switch fail {
			case "foreign":
				s.current.Items[0].DeviceID = idgen.New()
			case "new":
				s.current.Items[0].CreatedAt = s.b.CutAt
			case "future":
				s.current.Items[0].ChangedAt = s.b.CutAt
			case "no_quiesce":
				s.r.Quiesced = false
			}
			n, err := RepairPrefixes(t.Context(), s, s, s.r)
			if fail != "" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, n)
			require.Equal(t, []bool{false, true}, s.calls)
		})
	}
	r := newRepairCheck(t).r
	for _, devices := range [][]uuid.UUID{nil, {uuid.Nil}, {uuid.New()}, {r.DeviceIDs[0], r.DeviceIDs[0]}, make([]uuid.UUID, FoldDevices+1)} {
		r.DeviceIDs = devices
		require.Error(t, r.Validate())
	}
}
