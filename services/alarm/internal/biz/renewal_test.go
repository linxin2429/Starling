package biz_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

type stalled struct {
	*testutil.Fixture
	biz.Exports
	expire bool
}

func (s *stalled) afterDelay() {
	s.Clock.Advance(8 * time.Second)
	s.Revoked = s.expire
}

func (s *stalled) Route(ctx context.Context, tenant string, route biz.Route) (biz.Route, error) {
	s.afterDelay()
	return s.Fixture.Route(ctx, tenant, route)
}

func (s *stalled) Sign(ctx context.Context, task biz.Task, d time.Duration, verify func(context.Context) error,
) (biz.Link, error) {
	s.afterDelay()
	return s.Memory.Sign(ctx, task, d, verify)
}

func TestSlowDependencies(t *testing.T) {
	for _, revoked := range []bool{true, false} {
		f := testutil.New()
		e, ctx := f.Engine, f.Context(t)
		s := &stalled{Fixture: f, Exports: f.Memory, expire: revoked}
		e.Peers, e.Exports = s, s
		draft := f.Create(t, biz.Policy, f.Definition())
		_, err := e.Publish(ctx, f.Command(draft.ID, "policy", "publish"),
			biz.Publication{Kind: biz.Policy, Expected: draft.Revision})
		if revoked {
			require.ErrorIs(t, err, biz.ErrDenied)
		} else {
			require.NoError(t, err)
		}
		f.Revoked = false
		at := f.Clock.Now()
		spec := biz.ExportSpec{Kind: biz.Records, Query: biz.Query{Start: at.Add(-time.Hour), End: at}}
		task, err := e.CreateTask(ctx, f.Command("", "export", "create"), spec)
		require.NoError(t, err)
		task.State, task.Result = "succeeded", &biz.File{Expires: at.Add(time.Hour)}
		f.Memory.Exports[task.ID] = task
		link, err := e.Download(ctx, f.Command(task.ID, "export", "download"))
		if revoked {
			require.ErrorIs(t, err, biz.ErrDenied)
			require.Empty(t, link.URL)
		} else {
			require.NoError(t, err)
			require.NotEmpty(t, link.URL)
		}
	}
}

type slowReader struct {
	biz.Store
	f *testutil.Fixture
}

func (s *slowReader) Statistics(ctx context.Context, q biz.Query) (biz.Statistics, error) {
	v, err := s.Store.Statistics(ctx, q)
	s.f.Clock.Advance(6 * time.Second)
	return v, err
}

func TestLongRead(t *testing.T) {
	f, p := fixture(t)
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Clock.Advance(time.Second)
	now := f.Clock.Now()
	f.Engine.Store = &slowReader{Store: f.Engine.Store, f: f}
	v, err := f.Engine.Statistics(f.Context(t), f.Command("", "alarm", "stats"),
		biz.Query{Start: now.Add(-time.Minute), End: now})
	require.ErrorIs(t, err, biz.ErrDenied)
	require.Zero(t, v)
}
