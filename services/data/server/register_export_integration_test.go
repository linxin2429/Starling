//go:build integration

package server

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/stage"
)

type exportFixture struct {
	hooks settlementTrace
	query.Store
	query.Targets
	device, product uuid.UUID
	all             string
	now             time.Time
	revoke          atomic.Bool
	revision        atomic.Int64
}

func (f *exportFixture) Check(_ context.Context, g grant.Snapshot) (grant.Snapshot, error) {
	if f.revoke.Load() && g.Version > 0 {
		return grant.Snapshot{}, biz.ErrPermissionDenied
	}
	g.UV, g.PV = 1, 1
	g.Scope = query.Scope{RequireCurrent: true, OrgTreeVersion: 1, DataScope: principal.ScopeSelf, Creator: g.Creator()}
	if g.ID.String() == f.all {
		g.Scope.DataScope = principal.ScopeAll
	}
	g.Epochs = grant.Epochs{Tenant: 1, Principal: 1, Grant: 1}
	g.CanDispatch = func() bool { return g.Version == 0 || !f.revoke.Load() }
	return g, nil
}

func (f *exportFixture) CurrentTargets(_ context.Context, a query.Actor, s query.Selection) (query.TargetPage, error) {
	if !a.Scope.RequireCurrent || len(s.IDs) != 1 || s.IDs[0] != f.device {
		return query.TargetPage{}, biz.ErrDeviceNotFound
	}
	target := query.Target{ProductID: f.product, DeviceID: f.device}
	return query.TargetPage{Items: []query.Device{{Target: target}}}, nil
}

func (f *exportFixture) Directory(context.Context, uuid.UUID, uuid.UUID) (schema.Directory, error) {
	return schema.Directory{
		"seq":   {ID: "seq", Columns: []schema.Field{{Name: "c_seq", Type: tsl.TypeLong}}},
		"label": {ID: "label", Columns: []schema.Field{{Name: "c_label", Type: tsl.TypeText}}},
	}, nil
}

func (f *exportFixture) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return []route.Database{{Name: "iot_hot", KeepDays: 30}}, nil
}

func (f *exportFixture) Coverage(ctx context.Context, r coverage.Request) (coverage.Snapshot, error) {
	if r.ProductID != f.product || r.Source != coverage.Raw || r.Selection == nil || len(r.Selection.Paths) != 2 {
		return coverage.Snapshot{}, biz.ErrCoverageIncomplete
	}
	dbs, err := f.Databases(ctx, r.TenantID)
	return coverage.Snapshot{
		Databases: dbs, Epoch: f.product, Revision: f.revision.Load(), CompleteFrom: f.now.Add(-time.Hour),
	}, err
}

func (f *exportFixture) Properties(ctx context.Context, r query.PropertyRead, _ query.Pending) ([]query.Record, error) {
	if query.WorkloadFrom(ctx) != query.Export || r.DeviceID != f.device || !r.Ascending {
		return nil, biz.ErrPermissionDenied
	}
	return []query.Record{{TS: f.now.Add(-time.Second).UnixMilli(), Values: map[string]any{
		"seq": int64(9007199254740993), "label": "  =2+2",
	}}}, nil
}

func (f *exportFixture) setup(t *testing.T, w *wiring, users dlqIdentities) {
	t.Helper()
	f.all = users["all"].ID
	w.cfg.Export.MaxActiveTasks = 2
	w.cfg.Export.MaxDailyTasks = 7
	var err error
	w.rollout, err = (rollout.Config{Internal: audit.PlatformTenantID}).Compile("test")
	require.NoError(t, err)
	const prefix = "iot-exports/????????-????-????-????-????????????/data/*"
	storage, err := pkgtest.StartSeaweedFSWithActions(t.Context(), []string{"Read:" + prefix, "Write:" + prefix}, "iot-exports")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, storage.Terminate(context.Background())) })
	cfg := oss.DefaultConfig()
	cfg.Endpoint, cfg.AccessKey, cfg.SecretKey = storage.Endpoint, storage.AppAccessKey, storage.AppSecretKey
	f.hooks.TracerProvider = noop.NewTracerProvider()
	client, err := oss.Open(cfg, oss.Deps{Registerer: w.app.Metrics(), TracerProvider: &f.hooks})
	require.NoError(t, err)
	w.bucket, err = client.Bucket("iot-exports")
	require.NoError(t, err)
	require.Error(t, w.bucket.Checker().Check(t.Context()), "业务身份必须没有列桶权限")
	key, err := oss.TenantKey(uuid.MustParse(audit.PlatformTenantID), "alarm", "export", "probe")
	require.NoError(t, err)
	require.Error(t, w.bucket.Put(t.Context(), key, []byte("forbidden"), "application/octet-stream"))
	vis := query.NewVisibility(f, time.Second, w.app.Clock())
	ex := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: w.app.Clock(), Failures: 5}), nil)
	t.Cleanup(vis.Close)
	t.Cleanup(ex.Close)
	w.analytics = &analytics.Service{Proofs: f, Query: &query.Service{
		Visibility: vis, Routes: f, Catalog: f, Store: f, Executor: ex, Clock: w.app.Clock(), MaxBytes: 4 << 20,
	}}
	w.am = newAnalyticsMetrics(w.app.Metrics())
	w.control = &pg.Control{Evidence: pg.Evidence{DB: w.db, Clock: w.app.Clock()}, Audit: w.audit, Platform: w.platform}
	w.access = grant.Service{IAM: f, Visibility: vis, Observe: w.am.Grant}
}

func (f *exportFixture) request(format datav1.DataExportTask_Format) *datav1.CreateDataExportTaskRequest {
	return &datav1.CreateDataExportTaskRequest{
		RequestId: uuid.NewString(), DataExportTask: &datav1.DataExportTask{
			Format: format,
			Query: &datav1.DataExportQuery{
				Product: "products/" + f.product.String(), Devices: []string{"devices/" + f.device.String()},
				StartTime: timestamppb.New(f.now.Add(-time.Minute)), EndTime: timestamppb.New(f.now),
				Selector: &datav1.DataExportQuery_Raw{Raw: &datav1.RawExport{PropertyIds: []string{"seq", "label"}}},
			},
		},
	}
}

func (r *dlqRig) exportWait(t *testing.T, name string, state datav1.DataExportTask_State) *datav1.DataExportTask {
	t.Helper()
	var task *datav1.DataExportTask
	require.Eventually(t, func() bool {
		v, err := r.exports.GetDataExportTask(dlqCaller(t, "owner"), &datav1.GetDataExportTaskRequest{Name: name})
		task = v
		return err == nil && (v.State == state || v.State == datav1.DataExportTask_STATE_FAILED)
	}, 20*time.Second, 50*time.Millisecond)
	require.Equal(t, state, task.State, task)
	return task
}

// TestIntegrationExports 真实经过任务表、outbox、JetStream、执行器、审计和 S3 分片。
// 设备身份、IAM 和少量离散测点使用固定替身，测试撤权时机不依赖网络调度。
func TestIntegrationExports(t *testing.T) {
	t.Parallel()
	f := &exportFixture{product: idgen.New(), device: idgen.New(), now: clock.Real().Now().UTC().Truncate(time.Millisecond)}
	r := newTaskRig(t, func(w *wiring, users dlqIdentities) { f.setup(t, w, users) })
	ctx := dlqCaller(t, "owner")
	mustStart := func(request *datav1.CreateDataExportTaskRequest) *datav1.DataExportTask {
		got, err := r.exports.CreateDataExportTask(ctx, request)
		if err != nil {
			t.Fatalf("创建导出任务失败 %v %v", err, status.Convert(err).Details())
		}
		require.Equal(t, datav1.DataExportTask_STATE_QUEUED, got.State)
		require.Nil(t, got.Query)
		return got
	}
	csvRequest := f.request(datav1.DataExportTask_FORMAT_CSV)
	first := mustStart(csvRequest)
	again := mustStart(csvRequest)
	require.Equal(t, first.Name, again.Name)
	_, err := r.exports.CreateDataExportTask(dlqCaller(t, "peer"), csvRequest)
	require.Equal(t, codes.InvalidArgument, status.Code(err), err)
	extra := mustStart(f.request(datav1.DataExportTask_FORMAT_CSV))
	_, err = r.exports.CreateDataExportTask(ctx, f.request(datav1.DataExportTask_FORMAT_CSV))
	require.Equal(t, codes.ResourceExhausted, status.Code(err), err)
	cancel := &datav1.CancelDataExportTaskRequest{Name: extra.Name, RequestId: uuid.NewString()}
	for range 2 {
		canceled, err := r.exports.CancelDataExportTask(ctx, cancel)
		require.NoError(t, err)
		require.Equal(t, datav1.DataExportTask_STATE_CANCELED, canceled.State)
	}
	second := mustStart(f.request(datav1.DataExportTask_FORMAT_XLSX))
	r.exportVisibility(t, first)
	r.relay(t)
	dlqRun(t, r.w.app.Run)
	for _, v := range []*datav1.DataExportTask{first, second} {
		done := r.exportWait(t, v.Name, datav1.DataExportTask_STATE_SUCCEEDED)
		require.Equal(t, int64(1), done.GetResult().GetRowCount())
		require.Equal(t, "CURSOR", done.GetResult().GetConsistency())
		require.Equal(t, int32(100), done.ProgressPercent)
		r.exportCheckFile(t, done)
	}
	r.exportCheckURL(t, f, first.Name)
	for _, change := range []string{"cancel", "revoke", "coverage"} {
		t.Run(change, func(t *testing.T) { r.checkInFlightCompletion(t, f, change) })
	}
	f.revoke.Store(true)
	denied := mustStart(f.request(datav1.DataExportTask_FORMAT_CSV))
	failed := r.exportWait(t, denied.Name, datav1.DataExportTask_STATE_FAILED)
	require.Equal(t, int32(codes.PermissionDenied), failed.Error.Code)
	_, err = r.exports.CreateDataExportTask(ctx, f.request(datav1.DataExportTask_FORMAT_CSV))
	require.Equal(t, codes.ResourceExhausted, status.Code(err), err)
	r.exportUsage(t)
	r.exportCheckMultipart(t)
}

func (r *dlqRig) exportVisibility(t *testing.T, v *datav1.DataExportTask) {
	t.Helper()
	get := &datav1.GetDataExportTaskRequest{Name: v.Name}
	for _, token := range []string{"peer", "ordinary"} {
		_, err := r.exports.GetDataExportTask(dlqCaller(t, token), get)
		require.Equal(t, codes.NotFound, status.Code(err))
	}
	all := dlqCaller(t, "all")
	task, err := r.exports.GetDataExportTask(all, get)
	require.NoError(t, err)
	require.Equal(t, v.Creator, task.Creator)
	list := &datav1.ListDataExportTasksRequest{PageSize: 1, Filter: "state = STATE_QUEUED", OrderBy: "create_time asc"}
	page, err := r.exports.ListDataExportTasks(all, list)
	require.NoError(t, err)
	require.Equal(t, int32(2), page.TotalSize)
	require.Len(t, page.DataExportTasks, 1)
	require.NotEmpty(t, page.NextPageToken)
	list.PageToken = page.NextPageToken
	_, err = r.exports.ListDataExportTasks(dlqCaller(t, "owner"), list)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	last, err := r.exports.ListDataExportTasks(all, list)
	require.NoError(t, err)
	require.Empty(t, last.NextPageToken)
	require.NotEqual(t, page.DataExportTasks[0].Name, last.DataExportTasks[0].Name)
}

func (r *dlqRig) exportCheckFile(t *testing.T, v *datav1.DataExportTask) {
	t.Helper()
	suffix := "csv"
	if v.Format == datav1.DataExportTask_FORMAT_XLSX {
		suffix = "xlsx"
	}
	key, err := oss.TenantKey(uuid.MustParse(audit.PlatformTenantID), "data", "export",
		strings.TrimPrefix(v.Name, "dataExportTasks/"), "result."+suffix)
	require.NoError(t, err)
	body, err := r.w.bucket.Get(t.Context(), key, v.Result.SizeBytes)
	require.NoError(t, err)
	require.Len(t, body, int(v.Result.SizeBytes))
	if suffix == "csv" {
		rows, err := csv.NewReader(bytes.NewReader(body)).ReadAll()
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, []string{"device", "ts", "seq", "label"}, rows[0])
		require.Equal(t, "9007199254740993", rows[1][2])
		require.Equal(t, "'  =2+2", rows[1][3])
		return
	}
	archive, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	require.NoError(t, err)
	sheet, err := archive.Open("xl/worksheets/sheet1.xml")
	require.NoError(t, err)
	xml, err := io.ReadAll(io.LimitReader(sheet, 8192))
	require.NoError(t, err)
	require.NoError(t, sheet.Close())
	require.Contains(t, string(xml), "9007199254740993")
	require.NotContains(t, string(xml), "<f>")
	require.Equal(t, 8, bytes.Count(xml, []byte(`t="inlineStr"`)))
}

func (r *dlqRig) exportCheckURL(t *testing.T, f *exportFixture, name string) {
	t.Helper()
	ctx := dlqCaller(t, "owner")
	q := &datav1.GenerateDataExportTaskDownloadUrlRequest{Name: name, RequestId: uuid.NewString()}
	url, err := r.exports.GenerateDataExportTaskDownloadUrl(ctx, q)
	require.NoError(t, err)
	require.NotEmpty(t, url.DownloadUrl)
	require.True(t, url.ExpireTime.AsTime().After(f.now))
	_, err = r.exports.GenerateDataExportTaskDownloadUrl(ctx, q)
	require.Equal(t, codes.Aborted, status.Code(err), err)
	_, err = r.exports.CancelDataExportTask(ctx, &datav1.CancelDataExportTaskRequest{Name: name})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), err)
	f.revoke.Store(true)
	q.RequestId = uuid.NewString()
	_, err = r.exports.GenerateDataExportTaskDownloadUrl(dlqCaller(t, "all"), q)
	require.Equal(t, codes.PermissionDenied, status.Code(err), err)
}

func (r *dlqRig) exportUsage(t *testing.T) {
	t.Helper()
	ctx := db.WithTenant(t.Context(), audit.PlatformTenantID)
	err := r.db.App.InTx(ctx, func(ctx context.Context) error {
		tx := r.db.App.Conn(ctx)
		var usage struct{ ActiveExportCount, ExportCount, ActiveTaskCount int }
		if err := tx.Raw("SELECT active_export_count,export_count,active_task_count FROM data_tenant_usage WHERE tenant_id=?", audit.PlatformTenantID).Scan(&usage).Error; err != nil {
			return err
		}
		require.Equal(t, 7, usage.ExportCount)
		require.Zero(t, usage.ActiveExportCount)
		require.Zero(t, usage.ActiveTaskCount)
		var issued int64
		const q = `SELECT count(*) FROM data_request WHERE tenant_id=? AND method='sign_export' AND result_type='issued' AND response IS NULL`
		if err := tx.Raw(q, audit.PlatformTenantID).Scan(&issued).Error; err != nil {
			return err
		}
		require.Equal(t, int64(1), issued)
		return nil
	})
	require.NoError(t, err)
}

func (r *dlqRig) exportCheckMultipart(t *testing.T) {
	t.Helper()
	store := stage.Exports{Bucket: r.w.bucket}
	ctx := t.Context()
	file := export.File{Tenant: uuid.MustParse(audit.PlatformTenantID), Task: idgen.New(), Format: export.CSV}
	upload, err := store.Begin(ctx, file)
	require.NoError(t, err)
	// 真实 S3 验证非末片八兆、三字节尾片、同片号重试及完成应答丢失。
	first := bytes.Repeat([]byte{'a'}, 8<<20)
	last := []byte("z\r\n")
	_, err = store.Upload(ctx, file, upload, 1, first)
	require.NoError(t, err)
	parts := make([]export.Part, 2)
	for i, data := range [][]byte{first, last} {
		tag, err := store.Upload(ctx, file, upload, i+1, data)
		require.NoError(t, err)
		parts[i] = export.Part{Number: i + 1, ETag: tag, Bytes: len(data), Digest: sha256.Sum256(data)}
	}
	size := int64(len(first) + len(last))
	for range 2 {
		require.NoError(t, store.Complete(ctx, file, upload, parts, size))
	}
	require.ErrorIs(t, store.Head(ctx, file, size-1), export.ErrCheckpoint)
	key, err := oss.TenantKey(file.Tenant, "data", "export", file.Task.String(), "result.csv")
	require.NoError(t, err)
	sum, err := r.w.bucket.Digest(ctx, key, size)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(append(first, last...)), sum)
	require.NoError(t, r.w.bucket.Delete(ctx, key))
	require.ErrorIs(t, store.Head(ctx, file, size), export.ErrCheckpoint)
}
