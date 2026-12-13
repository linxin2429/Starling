package biz_test

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 导出任务用例的单测（第 6.9 节）：创建时的条件校验与范围快照、首步固化条件与计数、分片步骤的分页与分片、最后一步完成分片上传。

var (
	exportID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000e1")
	groupDyn = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000e2")
	groupSta = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000e3")
	otherPID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000e4")
)

// statementTimeout 返回查询池语句超时的错误（SQLSTATE 57014）。
func statementTimeout() error {
	return errorx.DeadlineExceeded(errorx.ReasonTimeout, "语句超时").WithMetadata("sqlstate", "57014")
}

// exportTask 返回 testUser 创建的导出任务（参数为条件 filter 与范围快照 snap）。
func exportTask(filter string, snap biz.ScopeSnapshot) *biz.Task {
	params, err := json.Marshal(biz.ExportParams{
		Filter: filter, DataScope: snap.DataScope, DepartmentIDs: snap.DepartmentIDs, Creator: snap.Creator,
	})
	if err != nil {
		panic(err)
	}
	return &biz.Task{
		ID: exportID, TenantID: testTenant, Kind: biz.TaskKindExport, State: biz.TaskRunning, Params: params,
		CreatedBy: testUser, CreatedAt: testNow,
	}
}

// withCheckpoint 写入导出任务的检查点。
func withCheckpoint(t *biz.Task, cp biz.ExportCheckpoint) *biz.Task {
	raw, err := json.Marshal(cp)
	if err != nil {
		panic(err)
	}
	t.Checkpoint = raw
	return t
}

func TestCreateExport(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		ctx      context.Context
		filter   string
		limitErr error
		groups   map[uuid.UUID]biz.StoredGroup
		quotaErr error
		reason   string
		// dslRule 非空时期望 *dsl.Error（service 映射为 field.filter）并计入被拒条件的指标。
		dslRule string
	}{
		{name: "invalid_dsl", ctx: adminCtx(), filter: `bogus = "x"`, dslRule: dsl.RuleUnknownField},
		{name: "rate_limited", ctx: adminCtx(), limitErr: biz.RateLimited(time.Second), reason: errorx.ReasonRateLimited},
		{
			name: "group_not_found", ctx: adminCtx(), filter: `group = "deviceGroups/` + groupDyn.String() + `"`,
			groups: map[uuid.UUID]biz.StoredGroup{}, dslRule: biz.RuleGroupNotFound,
		},
		{
			name: "daily_quota", ctx: adminCtx(), quotaErr: biz.QuotaExceeded(biz.QuotaExportTasksPerTenantPerDay),
			reason: errorx.ReasonQuotaExceeded,
		},
		{name: "ok", ctx: userCtx(principal.ScopeOrg, deptA), filter: `device_name="dev-*"  AND  group = "deviceGroups/` +
			groupDyn.String() + `"`, groups: map[uuid.UUID]biz.StoredGroup{groupDyn: {Dynamic: true, Filter: `state = STATE_ONLINE`}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			e.batch.err = tt.limitErr
			if tt.groups != nil {
				e.refs.EXPECT().Groups(gomock.Any(), testTenant, []uuid.UUID{groupDyn}).Return(tt.groups, nil)
			}
			var audits []biz.AuditEntry
			if (tt.reason == "" && tt.dslRule == "") || tt.quotaErr != nil {
				e.captureAudit(&audits)
				e.usage.EXPECT().AddActiveTask(gomock.Any(), testTenant, 5).Return(nil)
				day := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
				e.usage.EXPECT().AddExportTask(gomock.Any(), testTenant, day, 20).Return(tt.quotaErr)
			}
			task, err := e.uc.CreateExport(tt.ctx, testTenant, tt.filter)
			if tt.dslRule != "" {
				var de *dsl.Error
				require.ErrorAs(t, err, &de)
				assert.Equal(t, tt.dslRule, de.Rule)
				assert.Equal(t, 1, e.metrics.counts["filter:"+tt.dslRule], "被拒的条件计数")
				assert.Empty(t, e.store.tasks, "被拒时不建任务")
				return
			}
			if tt.reason != "" {
				assert.Equal(t, tt.reason, reasonOf(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, biz.TaskQueued, task.State)
			params, err := biz.ExportParamsOf(e.store.get(task.ID))
			require.NoError(t, err)
			assert.Equal(t, biz.ExportParams{
				Filter:    `device_name = "dev-*" AND group = "deviceGroups/` + groupDyn.String() + `"`,
				DataScope: principal.ScopeOrg, DepartmentIDs: []string{deptA.String()}, Creator: testUser,
			}, params, "保存规范化条件与未展开的范围快照")
			assert.Equal(t, []string{"device_export_task.created"}, actions(audits))
			assert.Equal(t, []int{1}, e.batch.calls)
		})
	}
}

func TestPrepareExportStart(t *testing.T) {
	t.Parallel()
	filter := `product_key = "a1B2c3D4e5F" AND (group = "deviceGroups/` + groupDyn.String() + `" OR group = "deviceGroups/` +
		groupSta.String() + `")`
	snap := biz.ScopeSnapshot{DataScope: principal.ScopeOrgAndBelow, DepartmentIDs: []string{deptA.String()}, Creator: testUser}
	groups := map[uuid.UUID]biz.StoredGroup{
		groupDyn: {Dynamic: true, Filter: `product_key = "b2C3d4E5f6G"`}, groupSta: {},
	}
	tests := []struct {
		name     string
		scopeErr error
		groups   map[uuid.UUID]biz.StoredGroup
		count    int64
		countErr error
		startErr error
		retry    bool
		failWith string
		metric   string
	}{
		{name: "iam_unavailable", scopeErr: biz.ErrUnavailable, retry: true},
		{name: "group_deleted", groups: map[uuid.UUID]biz.StoredGroup{groupSta: {}}, failWith: errorx.ReasonInvalidArgument},
		{
			name: "statement_timeout", groups: groups, countErr: statementTimeout(), failWith: errorx.ReasonTimeout,
			metric: "timeout:" + biz.QueryTimeoutExport,
		},
		{name: "db_unavailable", groups: groups, countErr: biz.ErrUnavailable, retry: true},
		{name: "limit_exceeded", groups: groups, count: 2001, failWith: biz.ErrDeviceExportLimitExceeded.Reason()},
		{name: "storage_unavailable", groups: groups, count: 7, startErr: biz.ErrUnavailable, retry: true},
		{name: "zero_rows", groups: groups, count: 0},
		{name: "ok", groups: groups, count: 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			e.rebuild(func(d *biz.TaskDeps) { d.Scope = fakeScope{err: tt.scopeErr} })
			if tt.groups != nil {
				e.refs.EXPECT().Groups(gomock.Any(), testTenant, gomock.Any()).Return(tt.groups, nil)
			}
			if _, ok := tt.groups[groupDyn]; ok {
				e.refs.EXPECT().ProductIDs(gomock.Any(), testTenant, []string{"a1B2c3D4e5F", "b2C3d4E5f6G"}).
					Return(map[string]uuid.UUID{"a1B2c3D4e5F": testProduct, "b2C3d4E5f6G": otherPID}, nil)
				e.exports.EXPECT().CountExport(gomock.Any(), testTenant, gomock.Any(), 2000).DoAndReturn(
					func(_ context.Context, _ uuid.UUID, q biz.ExportQuery, _ int) (int64, error) {
						assert.Equal(t, testNow, q.Upper, "上界时间为首步开始时间")
						assert.ElementsMatch(t, []string{deptA.String(), deptChild.String()}, q.Scope.OrgIDs,
							"以服务身份展开范围快照")
						return tt.count, tt.countErr
					})
			}
			if _, ok := tt.groups[groupDyn]; ok && tt.countErr == nil && tt.count <= 2000 {
				e.objects.EXPECT().StartExport(gomock.Any(), testTenant, exportID).Return("up-1", tt.startErr)
			}
			s, err := e.uc.PrepareExportStart(context.Background(), exportTask(filter, snap))
			if tt.metric != "" {
				assert.Equal(t, 1, e.metrics.counts[tt.metric])
			}
			if tt.retry {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			out := &outcome{}
			require.NoError(t, e.uc.ApplyExportStart(context.Background(), nil, s, out))
			if tt.failWith != "" {
				assert.Equal(t, []string{"fail"}, out.calls)
				assert.Equal(t, tt.failWith, reasonOf(out.err))
				if tt.name == "limit_exceeded" {
					var xe *errorx.Error
					require.ErrorAs(t, out.err, &xe)
					assert.Equal(t, "2000", xe.Metadata()["limit"])
				}
				return
			}
			assert.Equal(t, []string{"advance"}, out.calls)
			assert.Equal(t, 0, out.progress)
			var cp biz.ExportCheckpoint
			require.NoError(t, json.Unmarshal(out.checkpoint, &cp))
			assert.Equal(t, "up-1", cp.UploadID)
			assert.Equal(t, tt.count, cp.Total)
			assert.Equal(t, testNow, cp.Upper)
			assert.Nil(t, cp.Cursor)
			assert.Equal(t, biz.FrozenQuery{
				Filter: `product_key = "a1B2c3D4e5F" AND (group = "deviceGroups/` + groupDyn.String() +
					`" OR group = "deviceGroups/` + groupSta.String() + `")`,
				ProductIDs: map[string]uuid.UUID{"a1B2c3D4e5F": testProduct, "b2C3d4E5f6G": otherPID},
				Groups: map[uuid.UUID]biz.FrozenGroup{
					groupDyn: {Dynamic: true, Filter: `product_key = "b2C3d4E5f6G"`}, groupSta: {},
				},
				OrgIDs: []string{deptA.String(), deptChild.String()},
			}, cp.Query, "固化产品 ID、内联的动态分组条件与展开后的部门")
		})
	}
}

// exportDevice 返回第 i 台导出设备（tagBytes 为标签值的字节数，用于控制每行大小）。
func exportDevice(i, tagBytes int) *biz.Device {
	d := &biz.Device{
		ID: uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", 10000+i)), TenantID: testTenant,
		ProductID: testProduct, ProductKey: "a1B2c3D4e5F", Name: fmt.Sprintf("dev-%06d", i), Enabled: true,
		CreatedAt: testNow.Add(time.Duration(i) * time.Millisecond),
	}
	if tagBytes > 0 {
		d.Tags = map[string]string{"k": strings.Repeat("v", tagBytes)}
	}
	return d
}

// page 返回从 first 起的 n 台设备。
func page(first, n, tagBytes int) []*biz.Device {
	out := make([]*biz.Device, n)
	for i := range out {
		out[i] = exportDevice(first+i, tagBytes)
	}
	return out
}

// chunkTask 返回分片步骤的导出任务（检查点含固化的条件）。
func chunkTask(cp biz.ExportCheckpoint) *biz.Task {
	cp.UploadID, cp.Upper = "up-1", testNow
	cp.Query = biz.FrozenQuery{
		Filter: `group = "deviceGroups/` + groupDyn.String() + `"`, Unrestricted: true,
		Groups: map[uuid.UUID]biz.FrozenGroup{groupDyn: {Dynamic: true, Filter: `device_name = "dev-*"`}},
	}
	return withCheckpoint(exportTask("", biz.ScopeSnapshot{DataScope: principal.ScopeAll}), cp)
}

func TestExportChunkStep(t *testing.T) {
	t.Parallel()
	t.Run("first_part_until_done", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		var queries []biz.ExportQuery
		gomock.InOrder(
			e.exports.EXPECT().ListExport(gomock.Any(), testTenant, gomock.Any()).DoAndReturn(
				func(_ context.Context, _ uuid.UUID, q biz.ExportQuery) ([]*biz.Device, error) {
					queries = append(queries, q)
					return page(1, biz.ExportPageSize, 0), nil
				}),
			e.exports.EXPECT().ListExport(gomock.Any(), testTenant, gomock.Any()).DoAndReturn(
				func(_ context.Context, _ uuid.UUID, q biz.ExportQuery) ([]*biz.Device, error) {
					queries = append(queries, q)
					return page(1+biz.ExportPageSize, 3, 0), nil
				}),
		)
		var body []byte
		e.objects.EXPECT().UploadExportPart(gomock.Any(), testTenant, exportID, "up-1", int32(1), gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID, _ string, n int32, data []byte) (biz.ExportPart, error) {
				body = data
				return biz.ExportPart{Number: n, ETag: "e1", Size: int64(len(data))}, nil
			})
		task := chunkTask(biz.ExportCheckpoint{Total: 1003})
		c, err := e.uc.PrepareExportChunk(context.Background(), task)
		require.NoError(t, err)
		require.Len(t, queries, 2)
		assert.Nil(t, queries[0].After)
		assert.Equal(t, testNow, queries[0].Upper)
		assert.Equal(t, int32(biz.ExportPageSize), queries[0].Limit)
		require.NotNil(t, queries[1].After, "下一页从上一页最后一行之后读取")
		last := exportDevice(biz.ExportPageSize, 0)
		assert.Equal(t, biz.DeviceCursor{CreatedAt: last.CreatedAt, ID: last.ID}, *queries[1].After)
		require.NotNil(t, queries[0].Filter.Groups[groupDyn].Expr, "按固化的动态分组条件编译")
		assert.True(t, queries[0].Scope.Unrestricted)
		records, err := csv.NewReader(bytes.NewReader(body)).ReadAll()
		require.NoError(t, err)
		assert.Equal(t, biz.ExportHeader, records[0], "第一个分片以表头开始")
		assert.Len(t, records, 1004)
		assert.True(t, c.Done)
		assert.Equal(t, int64(1003), c.Rows)

		out := &outcome{}
		require.NoError(t, e.uc.ApplyExportChunk(context.Background(), task, c, out))
		assert.Equal(t, []string{"advance"}, out.calls)
		assert.Equal(t, 99, out.progress, "结束前进度至多 99")
		var cp biz.ExportCheckpoint
		require.NoError(t, json.Unmarshal(out.checkpoint, &cp))
		assert.True(t, cp.Done)
		assert.Equal(t, []biz.ExportPart{{Number: 1, ETag: "e1", Size: int64(len(body))}}, cp.Parts)
		assert.Equal(t, int64(1003), cp.Rows)
		assert.JSONEq(t, `{"rowCount":1003}`, string(out.result))
	})

	t.Run("part_size_bound", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		e.rebuild(func(d *biz.TaskDeps) { d.Limits.ExportMaxRows = 100000 })
		pages := 0
		e.exports.EXPECT().ListExport(gomock.Any(), testTenant, gomock.Any()).DoAndReturn(
			func(context.Context, uuid.UUID, biz.ExportQuery) ([]*biz.Device, error) {
				pages++
				return page(pages*biz.ExportPageSize, biz.ExportPageSize, 3000), nil
			}).Times(3)
		e.objects.EXPECT().UploadExportPart(gomock.Any(), testTenant, exportID, "up-1", int32(3), gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID, _ string, n int32, data []byte) (biz.ExportPart, error) {
				assert.GreaterOrEqual(t, len(data), biz.ExportPartBytes, "缓冲达到约 8 MiB 才上传")
				assert.False(t, bytes.HasPrefix(data, []byte("device,")), "后续分片不含表头")
				return biz.ExportPart{Number: n, ETag: "e3", Size: int64(len(data))}, nil
			})
		task := chunkTask(biz.ExportCheckpoint{
			Total: 10000, Rows: 2, Cursor: &biz.ExportCursor{CreatedAt: testNow, ID: exportID},
			Parts: []biz.ExportPart{{Number: 1, ETag: "e1", Size: 1}, {Number: 2, ETag: "e2", Size: 1}},
		})
		c, err := e.uc.PrepareExportChunk(context.Background(), task)
		require.NoError(t, err)
		assert.False(t, c.Done)
		assert.Equal(t, int64(2+3*biz.ExportPageSize), c.Rows)
		out := &outcome{}
		require.NoError(t, e.uc.ApplyExportChunk(context.Background(), task, c, out))
		assert.Equal(t, 30, out.progress)
	})

	t.Run("zero_rows_header_only", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		e.exports.EXPECT().ListExport(gomock.Any(), testTenant, gomock.Any()).Return(nil, nil)
		var body []byte
		e.objects.EXPECT().UploadExportPart(gomock.Any(), testTenant, exportID, "up-1", int32(1), gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID, _ string, n int32, data []byte) (biz.ExportPart, error) {
				body = data
				return biz.ExportPart{Number: n, ETag: "e0", Size: int64(len(data))}, nil
			})
		task := chunkTask(biz.ExportCheckpoint{Total: 0})
		c, err := e.uc.PrepareExportChunk(context.Background(), task)
		require.NoError(t, err)
		assert.True(t, c.Done)
		assert.Zero(t, c.Rows)
		records, err := csv.NewReader(bytes.NewReader(body)).ReadAll()
		require.NoError(t, err)
		assert.Equal(t, [][]string{biz.ExportHeader}, records, "零行导出仍写出仅含表头的 CSV")
		out := &outcome{}
		require.NoError(t, e.uc.ApplyExportChunk(context.Background(), task, c, out))
		var cp biz.ExportCheckpoint
		require.NoError(t, json.Unmarshal(out.checkpoint, &cp))
		assert.True(t, cp.Done)
		assert.Len(t, cp.Parts, 1)
	})

	t.Run("nothing_left", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		e.exports.EXPECT().ListExport(gomock.Any(), testTenant, gomock.Any()).Return(nil, nil)
		task := chunkTask(biz.ExportCheckpoint{Total: 1, Rows: 1, Parts: []biz.ExportPart{{Number: 1}}})
		c, err := e.uc.PrepareExportChunk(context.Background(), task)
		require.NoError(t, err)
		assert.Nil(t, c.Part, "没有新内容时不上传")
		assert.True(t, c.Done)
		out := &outcome{}
		require.NoError(t, e.uc.ApplyExportChunk(context.Background(), task, c, out))
		var cp biz.ExportCheckpoint
		require.NoError(t, json.Unmarshal(out.checkpoint, &cp))
		assert.Len(t, cp.Parts, 1)
	})

	failures := []struct {
		name     string
		listErr  error
		rows     int64
		failWith string
		retry    bool
	}{
		{name: "statement_timeout", listErr: statementTimeout(), failWith: errorx.ReasonTimeout},
		{name: "db_unavailable", listErr: biz.ErrUnavailable, retry: true},
		{name: "over_limit", rows: 1999, failWith: biz.ErrDeviceExportLimitExceeded.Reason()},
	}
	for _, tt := range failures {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			e.exports.EXPECT().ListExport(gomock.Any(), testTenant, gomock.Any()).Return(page(1, 5, 0), tt.listErr)
			task := chunkTask(biz.ExportCheckpoint{Total: 2000, Rows: tt.rows})
			c, err := e.uc.PrepareExportChunk(context.Background(), task)
			if tt.retry {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			out := &outcome{}
			require.NoError(t, e.uc.ApplyExportChunk(context.Background(), task, c, out))
			assert.Equal(t, []string{"fail"}, out.calls)
			assert.Equal(t, tt.failWith, reasonOf(out.err))
		})
	}

	t.Run("upload_failure", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		e.exports.EXPECT().ListExport(gomock.Any(), testTenant, gomock.Any()).Return(page(1, 5, 0), nil)
		e.objects.EXPECT().UploadExportPart(gomock.Any(), testTenant, exportID, "up-1", int32(1), gomock.Any()).
			Return(biz.ExportPart{}, biz.ErrUnavailable)
		_, err := e.uc.PrepareExportChunk(context.Background(), chunkTask(biz.ExportCheckpoint{Total: 5}))
		assert.Equal(t, errorx.ReasonUnavailable, reasonOf(err))
	})

	t.Run("corrupted_checkpoint", func(t *testing.T) {
		t.Parallel()
		e := newTaskEnv(t)
		task := chunkTask(biz.ExportCheckpoint{})
		task.Checkpoint = []byte(`{"query":{"filter":"bogus ="}}`)
		_, err := e.uc.PrepareExportChunk(context.Background(), task)
		require.Error(t, err)
		task.Checkpoint = []byte(`{`)
		_, err = e.uc.PrepareExportChunk(context.Background(), task)
		require.Error(t, err)
	})
}

func TestExportCompleteStep(t *testing.T) {
	t.Parallel()
	parts := []biz.ExportPart{{Number: 1, ETag: "e1", Size: 10}, {Number: 2, ETag: "e2", Size: 5}}
	tests := []struct {
		name     string
		complete error
		statSize int64
		statErr  error
		wantErr  bool
	}{
		{name: "completed"},
		{name: "redo_already_completed", complete: biz.ErrObjectNotFound, statSize: 15},
		{name: "redo_size_mismatch", complete: biz.ErrObjectNotFound, statSize: 14, wantErr: true},
		{name: "redo_object_missing", complete: biz.ErrObjectNotFound, statErr: biz.ErrObjectNotFound, wantErr: true},
		{name: "storage_unavailable", complete: biz.ErrUnavailable, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTaskEnv(t)
			task := chunkTask(biz.ExportCheckpoint{Total: 3, Rows: 3, Done: true, Parts: parts})
			e.objects.EXPECT().CompleteExport(gomock.Any(), testTenant, exportID, "up-1", parts).Return("k/devices.csv",
				tt.complete)
			if errors.Is(tt.complete, biz.ErrObjectNotFound) {
				e.objects.EXPECT().StatExport(gomock.Any(), testTenant, exportID).Return("k/devices.csv", tt.statSize,
					tt.statErr)
			}
			d, err := e.uc.PrepareExportComplete(context.Background(), task)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			out := &outcome{}
			require.NoError(t, e.uc.ApplyExportComplete(context.Background(), task, d, out))
			assert.Equal(t, []string{"succeed"}, out.calls)
			assert.JSONEq(t, `{"rowCount":3,"file":{"key":"k/devices.csv","sizeBytes":15}}`, string(out.result))
		})
	}
}

// TestExportResultFile 覆盖导出结果文件的读取：只有 devices 文件，成功后可签发下载地址。
func TestExportResultFile(t *testing.T) {
	t.Parallel()
	task := withResult(exportTask("", biz.ScopeSnapshot{}),
		biz.ExportResult{RowCount: 1, File: &biz.TaskFile{Key: "k", SizeBytes: 2}})
	f, err := biz.ResultFile(task, biz.TaskFileDevices)
	require.NoError(t, err)
	assert.Equal(t, &biz.TaskFile{Key: "k", SizeBytes: 2}, f)
	f, err = biz.ResultFile(task, biz.TaskFileResult)
	require.NoError(t, err)
	assert.Nil(t, f, "导出没有导入的结果文件")
	task.Result = []byte(`{`)
	_, err = biz.ResultFile(task, biz.TaskFileDevices)
	require.Error(t, err)
}
