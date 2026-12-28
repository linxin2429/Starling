package inspection

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

type foldStore struct {
	*seedStore
	proof   coverage.Snapshot
	rows    []FoldRow
	data    []analytics.Sample
	commits []FoldCommit
	reads   []analytics.SampleRead
	invalid []string
	done    bool
	after   uuid.UUID
}

func (s *foldStore) FoldPage(context.Context, Baseline) ([]FoldRow, error) {
	return s.rows, s.fail("page")
}

func (s *foldStore) Coverage(context.Context, coverage.Request) (coverage.Snapshot, error) {
	if s.failAt == "expired" {
		return coverage.Snapshot{}, biz.ErrCoverageIncomplete
	}
	return s.proof, s.fail("proof")
}

func (s *foldStore) CommitFold(_ context.Context, c FoldCommit) error {
	s.commits = append(s.commits, c)
	return s.fail("commit")
}

func (s *foldStore) FinishFold(_ context.Context, _ Baseline, after uuid.UUID, done bool) error {
	s.done, s.after = done, after
	return s.fail("finish")
}

func (s *foldStore) Samples(ctx context.Context, r analytics.SampleRead, _ query.Pending) ([]analytics.Sample, error) {
	if query.WorkloadFrom(ctx) != query.Rollup || r.Limit > 1000 {
		return nil, biz.ErrCoverageIncomplete
	}
	s.reads = append(s.reads, r)
	if len(s.data) == 0 || !r.After.TS.IsZero() {
		return nil, s.fail("samples")
	}
	return s.data, s.fail("samples")
}

func folding(t *testing.T) (Maintenance, *foldStore) {
	t.Helper()
	s := &foldStore{seedStore: newSeedStore()}
	s.b.FinishedAt = s.b.CutAt
	s.rows = []FoldRow{{Target: s.pages[""].Items[0].Target, CutAt: s.b.CutAt}}
	s.proof = coverage.Snapshot{
		Epoch: s.b.SourceEpoch, Revision: 1, RouteRevision: 2, Databases: []route.Database{{Name: "d30", KeepDays: 30}},
		Prefix: coverage.Prefix{
			Verified: true, CutAt: s.b.CutAt, EffectiveAt: s.b.CutAt.Add(-time.Hour), Epoch: 5, Rank: 2, Revision: 3,
		},
	}
	s.b.RouteRevision = s.proof.RouteRevision
	for i, epoch := range []int64{4, 5, 6, 6} {
		s.data = append(s.data, analytics.Sample{
			Cursor: query.Cursor{TS: s.b.CutAt.Add(time.Duration(i) * time.Minute), MID: idgen.New()},
			Epoch:  epoch, Rank: 2, Value: "SLEEP",
		})
	}
	breaker := query.NewBreaker(query.BreakerOptions{Failures: 2, Clock: clock.NewFake(s.b.Target)})
	exec := query.NewExecutor(8, 4, breaker, nil)
	t.Cleanup(exec.Close)
	return Maintenance{
		Store: s, Devices: s, Samples: s, Executor: exec,
		Invalid: func(_ context.Context, cause string) { s.invalid = append(s.invalid, cause) },
	}, s
}

func TestInspectionFolding(t *testing.T) {
	cases := []string{"", "claim", "page", "samples", "proof", "commit", "finish", "stage", "expired", "missing"}
	for _, failAt := range cases {
		m, s := folding(t)
		s.failAt = failAt
		more, err := m.Step(t.Context(), s.b.TenantID, s.b.Target)
		switch failAt {
		case "":
			require.NoError(t, err)
			require.False(t, more)
			require.True(t, s.done)
			require.Equal(t, s.rows[0].DeviceID, s.after)
			require.Len(t, s.commits, 1)
			c := s.commits[0]
			require.True(t, c.Complete)
			require.Equal(t, s.b.Target, c.State.Next.CutAt)
			require.Equal(t, int64(6), c.State.Next.Epoch)
			require.Equal(t, s.data[2].TS, c.State.Next.EffectiveAt)
			require.True(t, s.strong)
		case "expired":
			require.NoError(t, err)
			require.Equal(t, []string{"expired"}, s.invalid)
			require.Empty(t, s.commits)
		default:
			require.Error(t, err)
		}
	}
}

func TestInspectionFoldResume(t *testing.T) {
	m, s := folding(t)
	ctx := t.Context()
	stream := analytics.Stream{Store: s, Executor: m.Executor, Now: s.b.Target, Limit: 1000}
	done, err := m.fold(ctx, s.b, s.rows[0], &stream)
	require.NoError(t, err)
	require.False(t, done)
	state := s.commits[0].State
	require.False(t, s.commits[0].Complete)
	require.Equal(t, s.data[0].Cursor, state.After)
	require.Equal(t, s.proof.Prefix.EffectiveAt, state.Next.EffectiveAt)
	s.rows[0].State = state
	_, err = m.Step(ctx, s.b.TenantID, s.b.Target)
	require.NoError(t, err)
	require.Equal(t, state.After, s.reads[1].After)
	s.proof.Prefix.Revision++
	_, err = m.Step(ctx, s.b.TenantID, s.b.Target)
	require.NoError(t, err)
	require.Empty(t, s.reads[2].After)
	stream.Limit = 999
	done, err = m.fold(ctx, s.b, s.rows[0], &stream)
	require.NoError(t, err)
	require.False(t, done)
	s.data[0].Rank = 0
	_, err = m.Step(ctx, s.b.TenantID, s.b.Target)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
}

func TestInspectionFoldLimits(t *testing.T) {
	m, s := folding(t)
	ctx := t.Context()
	run := func() error { _, err := m.Step(ctx, s.b.TenantID, s.b.Target); return err }
	s.proof.Prefix.Verified = false
	require.NoError(t, run())
	require.Equal(t, []string{"missing"}, s.invalid)
	s.proof.Prefix.Verified = true
	s.proof.Epoch = idgen.New()
	require.ErrorIs(t, run(), biz.ErrCoverageIncomplete)
	s.rows = make([]FoldRow, FoldDevices+1)
	require.ErrorIs(t, run(), biz.ErrCoverageIncomplete)
	s.b.FinishedAt = time.Time{}
	require.NoError(t, run())
	require.True(t, s.strong)
}
