//go:build integration

package data_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/oss"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/data/migrations"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

// 对象存储可模拟上传响应丢失和意外改写。接口的真实互通由 server 的集成测试覆盖。
type stageBucket struct {
	body    []byte
	expire  time.Time
	damaged bool
	aborts  int
}

func (*stageBucket) CreateMultipartUpload(context.Context, oss.Key, string) (string, error) {
	return "part-a", nil
}

func (b *stageBucket) UploadPart(_ context.Context, _ oss.Key, _ string, part int32, content []byte) (oss.Part, error) {
	if b.body != nil && !bytes.Equal(b.body, content) {
		return oss.Part{}, errors.New("重试分片字节不一致")
	}
	b.body = slices.Clone(content)
	return oss.Part{Number: part, ETag: "v1"}, nil
}

func (*stageBucket) CompleteMultipartUpload(context.Context, oss.Key, string, []oss.Part) error {
	return errors.New("完成回包失联")
}

func (b *stageBucket) AbortMultipartUpload(context.Context, oss.Key, string) error {
	b.aborts++
	return oss.ErrNotFound
}

func (b *stageBucket) Head(context.Context, oss.Key) (oss.ObjectInfo, error) {
	return oss.ObjectInfo{Size: int64(len(b.body)), ContentType: "text/csv"}, nil
}

func (b *stageBucket) Digest(context.Context, oss.Key, int64) ([sha256.Size]byte, error) {
	if b.damaged {
		return sha256.Sum256([]byte("意外改写")), nil
	}
	return sha256.Sum256(b.body), nil
}

func (b *stageBucket) PresignGet(context.Context, oss.Key, time.Duration) (oss.PresignedRequest, error) {
	return oss.PresignedRequest{Expires: b.expire, URL: "signed"}, nil
}

type exportProgress struct {
	lro.StepContext
	t      *lro.Task
	result biz.File
}

func (c *exportProgress) Advance(cp, _ json.RawMessage, pct int) error {
	if pct < 0 || pct > 95 || len(cp) > lro.MaxCheckpointBytes {
		return lro.ErrInvalidTask
	}
	c.t.Checkpoint = slices.Clone(cp)
	return nil
}

func (c *exportProgress) Succeed(result json.RawMessage) error {
	return biz.Restore(result, &c.result)
}

func (c *exportProgress) run(ctx context.Context, t *testing.T, e *data.Exports) {
	t.Helper()
	item, err := e.Prepare(ctx, c.t)
	testutil.OK(t, err)
	err = e.Repo.InTx(ctx, c.t.TenantID.String(), func(ctx context.Context) error {
		return e.Apply(ctx, e.Repo.App.Conn(ctx), c.t, item, c)
	})
	testutil.OK(t, err)
}

func testExports(t *testing.T, pg *pkgtest.Postgres) {
	f, r, pools := setupPools(t, pg)
	ctx := f.Context(t)
	b := &stageBucket{}
	e := &data.Exports{Repo: r, Bucket: b, Verify: f.Engine.CheckExport}
	store, err := lro.NewStore(migrations.TaskTable, r.Writer, lro.StoreOptions{
		Service: "alarm", Clock: f.Clock, OnTerminal: e.OnTerminal, AfterTerminal: e.AfterTerminal,
	})
	testutil.OK(t, err)
	e.Store, f.Engine.Exports = store, e
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	f.Clock.Advance(time.Second)
	at := f.Clock.Now()
	spec := biz.ExportSpec{Kind: biz.Records, Query: biz.Query{Start: at.Add(-time.Hour), End: at}}
	task, err := f.Engine.CreateTask(ctx, f.Command("", "export", "create"), spec)
	testutil.OK(t, err)
	row := &exportProgress{}
	err = r.InTx(ctx, task.TenantID, func(ctx context.Context) error {
		var err error
		row.t, err = store.Get(ctx, r.App.Conn(ctx), uuid.MustParse(task.TenantID), uuid.MustParse(task.ID))
		return err
	})
	testutil.OK(t, err)
	bad := *row.t
	bad.CreatedBy = "user:" + idgen.NewString()
	_, err = e.Prepare(ctx, &bad)
	require.True(t, mq.IsPermanent(err))
	f.Revoked = true
	_, err = e.Prepare(ctx, row.t)
	require.True(t, mq.IsPermanent(err))
	f.Revoked = false
	row.run(ctx, t, e)
	row.run(ctx, t, e)
	testutil.OK(t, migrations.Ready(ctx, r.App, at))
	require.Error(t, migrations.Ready(ctx, r.App, at.AddDate(0, 5, 0)))
	part := migrations.PartitionSpecs(pools.Roles, 180*24*time.Hour, pools.Migrator)[0]
	ok, err := part.BeforeDetach(ctx, spec.Query.Start, at)
	testutil.OK(t, err)
	require.False(t, ok)
	ok, err = part.BeforeDetach(ctx, at, at.Add(time.Hour))
	testutil.OK(t, err)
	require.True(t, ok)
	_, err = e.Prepare(ctx, row.t)
	testutil.OK(t, err)
	f.Apply(t, f.Signal(p, 2, biz.Clear))
	row.run(ctx, t, e)
	require.Contains(t, string(b.body), ",NOTIFICATION,QUEUED,")
	require.NotContains(t, string(b.body), ",CLEAR,")
	b.damaged = true
	_, err = e.Prepare(ctx, row.t)
	require.ErrorIs(t, err, biz.ErrFile)
	b.damaged = false
	row.run(ctx, t, e)
	require.Equal(t, int32(2), row.result.RowCount)
	require.Equal(t, at.Add(7*24*time.Hour), row.result.Expires)
	checkExportAccess(ctx, t, e, b, task, row.result)
	cancelExport(ctx, t, f, e, row.t, b)
}

func checkExportAccess(ctx context.Context, t *testing.T, e *data.Exports, b *stageBucket, v biz.Task, file biz.File) {
	t.Helper()
	permit := func(context.Context) error { return nil }
	v.Result, v.State = &file, "succeeded"
	b.expire = file.Expires.Add(time.Minute)
	_, err := e.Sign(ctx, v, time.Minute, permit)
	require.ErrorIs(t, err, biz.ErrFile)
	b.expire = file.Expires.Add(-time.Hour)
	_, err = e.Sign(ctx, v, time.Minute, func(context.Context) error { return biz.ErrDenied })
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = e.Sign(ctx, v, time.Millisecond, permit)
	require.ErrorIs(t, err, biz.ErrFile)
	b.damaged = true
	_, err = e.Sign(ctx, v, time.Minute, permit)
	require.ErrorIs(t, err, biz.ErrFile)
	b.damaged = false
	file.Size++
	_, err = e.Sign(ctx, v, time.Minute, permit)
	require.ErrorIs(t, err, biz.ErrFile)
	file.Key = "other"
	_, err = e.Sign(ctx, v, time.Minute, permit)
	require.ErrorIs(t, err, biz.ErrFile)
}

func cancelExport(ctx context.Context, t *testing.T, f *testutil.Fixture, e *data.Exports, task *lro.Task, b *stageBucket) {
	t.Helper()
	tid, id := task.TenantID.String(), task.ID.String()
	for range 2 {
		canceled, err := f.Engine.CancelTask(ctx, f.Command(id, "export", "cancel"))
		testutil.OK(t, err)
		require.Equal(t, "canceled", canceled.State)
	}
	testutil.OK(t, e.AfterTerminal(ctx, task, lro.StateCanceled))
	require.Equal(t, 1, b.aborts)
	testutil.OK(t, e.AfterTerminal(ctx, task, lro.StateSucceeded))
	require.Equal(t, 1, b.aborts)
	err := e.Repo.InTx(ctx, tid, func(ctx context.Context) error {
		tx := e.Repo.App.Conn(ctx)
		toDelete := []lro.ExpiredTask{{Kind: "export", ID: task.ID}}
		if err := e.OnDeleteExpired(ctx, tx, task.TenantID, toDelete); err != nil {
			return err
		}
		var remaining int
		return tx.Raw("SELECT count(1) FROM alarm_export_spec WHERE tenant_id=? AND task_id=?", tid, id).Row().Scan(&remaining)
	})
	testutil.OK(t, err)
	_, err = f.Engine.Task(ctx, f.Command(id, "export", "read"))
	require.ErrorIs(t, err, biz.ErrTaskNotFound)
	testutil.OK(t, e.AuditCleanup(ctx, 1, 0))
}
