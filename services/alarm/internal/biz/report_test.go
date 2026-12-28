package biz_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func TestReportBoundaries(t *testing.T) {
	f, p := fixture(t)
	e, ctx := f.Engine, f.Context(t)
	a := f.Apply(t, f.Signal(p, 1, biz.Raise))
	c := f.Command(a.AlarmID, "alarm", "statistics")
	f.Clock.Advance(time.Second)
	now := f.Clock.Now()
	q := biz.Query{Start: now.Add(-time.Hour), End: now}
	s, err := e.Statistics(ctx, c, q)
	require.NoError(t, err)
	require.Equal(t, "UTC", s.Query.TimeZone)
	require.Equal(t, now, s.Query.Snapshot)
	require.Equal(t, int64(1), s.Total.Instances)
	for _, mutate := range []func(*biz.Query){
		func(q *biz.Query) { q.Top = 101 },
		func(q *biz.Query) { q.GroupBy = "unknown" },
		func(q *biz.Query) { q.GroupBy = "LEVEL"; q.Top = 3 },
		func(q *biz.Query) { q.RankHits = true },
		func(q *biz.Query) { q.AlarmID = a.AlarmID },
		func(q *biz.Query) { q.Start = now },
		func(q *biz.Query) { q.Start = now.Add(-32 * 24 * time.Hour) },
		func(q *biz.Query) { q.Snapshot = now.Add(time.Minute) },
		func(q *biz.Query) { q.Snapshot = now.Add(-time.Minute) },
		func(q *biz.Query) { q.TimeZone = "Mars" },
		func(q *biz.Query) { q.DeviceIDs = []string{f.Device, f.Device} },
		func(q *biz.Query) { q.DeviceIDs = []string{f.Device}; q.Platform = true },
	} {
		bad := q
		mutate(&bad)
		_, err := e.Statistics(ctx, c, bad)
		require.Error(t, err)
	}
	_, err = e.History(ctx, c, q, biz.RecordCursor{}, 1)
	require.ErrorIs(t, err, biz.ErrInvalid)
	q.AlarmID = a.AlarmID
	_, err = e.History(ctx, c, q, biz.RecordCursor{}, 502)
	require.ErrorIs(t, err, biz.ErrInvalid)
	q.Start = now.Add(-32 * 24 * time.Hour)
	_, err = e.History(ctx, c, q, biz.RecordCursor{}, 1)
	require.ErrorIs(t, err, biz.ErrRange)
}

func TestExport(t *testing.T) {
	f := testutil.New()
	e, ctx := f.Engine, f.Context(t)
	at := f.Clock.Now()
	spec := biz.ExportSpec{Kind: biz.Stats, Query: biz.Query{
		Start: at.Add(-24 * time.Hour), End: at, GroupBy: "DEVICE", TimeZone: "Asia/Shanghai", Top: 10,
	}}
	create := f.Command("", "export", "create")
	task, err := e.CreateTask(ctx, create, spec)
	require.NoError(t, err)
	require.NotEmpty(t, task.Spec.Grant.ID)
	replay, err := e.CreateTask(ctx, create, spec)
	require.NoError(t, err)
	require.Equal(t, replay.ID, task.ID)
	require.Equal(t, 1, f.Memory.Usage["exports"])
	require.NoError(t, e.CheckExport(ctx, task.TenantID, task.Spec))
	list, err := e.Tasks(ctx, create, listing.Query{})
	require.NoError(t, err)
	require.Len(t, list.Rows, 1)
	cmd := f.Command(task.ID, "export", "download")
	_, err = e.Download(ctx, cmd)
	require.ErrorIs(t, err, biz.ErrFile)
	task.State, task.Result = "succeeded", &biz.File{Expires: at.Add(time.Hour)}
	f.Memory.Exports[task.ID] = task
	link, err := e.Download(ctx, cmd)
	require.NoError(t, err)
	require.NotEmpty(t, link.URL)
	_, err = e.Download(ctx, cmd)
	require.ErrorIs(t, err, biz.ErrConflict)
	f.Revoked = true
	_, err = e.Download(ctx, f.Command(task.ID, "export", "download"))
	require.ErrorIs(t, err, biz.ErrDenied)
	f.Revoked = false
	f.Limited = true
	list, err = e.Tasks(ctx, create, listing.Query{})
	require.NoError(t, err)
	require.Len(t, list.Rows, 1)
	task.Creator = "user:" + idgen.NewString()
	f.Memory.Exports[task.ID] = task
	_, err = e.Task(ctx, cmd)
	require.ErrorIs(t, err, biz.ErrTaskNotFound)
	_, err = e.CreateTask(ctx, f.Command("", "export", "create"), spec)
	require.ErrorIs(t, err, biz.ErrDenied)
	f.Limited = false
	task, err = e.CreateTask(ctx, f.Command("", "export", "create"), spec)
	require.NoError(t, err)
	e.Gate = rollout.Gate{}
	require.ErrorIs(t, e.CheckExport(ctx, task.TenantID, task.Spec), biz.ErrDenied)
	canceled, err := e.CancelTask(ctx, f.Command(task.ID, "export", "cancel"))
	require.NoError(t, err)
	require.True(t, canceled.CancelRequested)
}
