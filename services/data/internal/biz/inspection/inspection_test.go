package inspection

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

type fakeInspection struct {
	page        Page
	busy, saved bool
	failAt      string
	failure     error
	auditErr    error
}

func (f *fakeInspection) check(action string) error {
	if f.failAt == action {
		return context.DeadlineExceeded
	}
	return nil
}

func (f *fakeInspection) ClaimInspection(context.Context) (Lease, error) {
	if f.busy {
		return Lease{}, nil
	}
	return Lease{ID: idgen.New()}, f.check("lease")
}

func (f *fakeInspection) InspectionPage(context.Context, Lease) (Page, error) {
	return f.page, f.check("page")
}

func (f *fakeInspection) PublicationCurrent(_ context.Context, w Published) (bool, error) {
	return w.Revision == 1, f.check("current")
}

func (f *fakeInspection) SaveInspection(_ context.Context, _ Lease, p Page) error {
	if err := f.check("save"); err != nil {
		return err
	}
	f.saved = true
	f.page = p
	return nil
}

func (f *fakeInspection) FailInspection(ctx context.Context, _ Lease, cause error) error {
	if _, ok := ctx.Deadline(); ok && ctx.Err() == nil {
		f.failure = cause
	}
	return f.auditErr
}

func TestInspectionSchedule(t *testing.T) {
	due := time.Date(2026, 12, 1, 2, 10, 0, 0, time.UTC)
	for _, tc := range []struct {
		offset time.Duration
		days   int
	}{{0, 0}, {time.Second, 0}, {-time.Second, -1}, {48 * time.Hour, 2}, {-24 * time.Hour, -1}} {
		now := due.Add(tc.offset).In(time.FixedZone("UTC+8", 8*3600))
		require.Equal(t, due.AddDate(0, 0, tc.days), Due(now))
		require.True(t, ValidPlan(Due(now), now))
		require.False(t, ValidPlan(Due(now).Add(-time.Millisecond), now))
		require.False(t, ValidPlan(Due(now).Add(24*time.Hour), now))
		require.False(t, ValidPlan(time.Time{}, now))
	}
}

func TestInspectionPage(t *testing.T) {
	for _, failAt := range []string{"", "lease", "page", "count", "current", "save"} {
		f := &fakeInspection{failAt: failAt, page: Page{Windows: []Published{
			{Revision: 1, Rows: 4}, {Revision: 1, Rows: 5}, {Revision: 2, Rows: 3},
		}}}
		s := Service{Ledger: f, Count: func(context.Context, Published) (int64, error) { return 5, f.check("count") }}
		results, worked, err := s.Step(t.Context())
		if failAt != "" {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.False(t, worked)
			require.False(t, f.saved)
			require.Nil(t, results)
			if failAt == "lease" {
				require.NoError(t, f.failure)
			} else {
				require.ErrorIs(t, f.failure, context.DeadlineExceeded)
			}
			continue
		}
		require.NoError(t, err)
		require.True(t, worked && f.saved)
		require.NoError(t, f.failure)
		require.Equal(t, int64(1), results.Total())
		require.Equal(t, Findings{"batch": 1}, f.page.Findings)
	}
	f := &fakeInspection{busy: true}
	s := Service{Ledger: f}
	_, worked, err := s.Step(t.Context())
	require.NoError(t, err)
	require.False(t, worked)
	require.NoError(t, f.failure)
	f.busy = false
	f.page.Windows = make([]Published, HistorySize+1)
	f.auditErr = biz.ErrUnavailable
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = s.Step(ctx)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.ErrorIs(t, f.failure, biz.ErrCoverageIncomplete)
}
