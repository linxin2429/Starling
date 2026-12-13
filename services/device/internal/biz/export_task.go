package biz

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/dsl"
)

// 导出任务（设计第 6.9 节）：创建时校验 DSL 并保存规范形式与创建者的范围快照；执行分三类步骤（导出不注册收尾步骤，取消与
// 失败直接进入终态，终态钩子中止分片上传）：
//
//   - step 0：以服务身份展开范围快照、解析引用并固化条件，计数到上限 + 1，开始分片上传；
//   - 分片步骤：按 (created_at, id) 键集逐页读取（每页一个只读短事务），格式化到约 ExportPartBytes 后上传一个分片；
//   - 最后一步：完成分片上传（重做时若已完成，以对象大小核对），任务成功。

// 导出的分页与分片参数。
const (
	// ExportPageSize 是导出每页读取的设备数。
	ExportPageSize = 1000
	// ExportPartBytes 是导出分片的目标大小（S3 要求除最后一片外每片 ≥ 5 MiB）。
	ExportPartBytes = 8 << 20
)

// ExportParams 是导出任务的参数：规范化条件与创建者的数据范围快照（不展开部门，第 6.9 节）。
type ExportParams struct {
	Filter        string              `json:"filter"`
	DataScope     principal.DataScope `json:"dataScope"`
	DepartmentIDs []string            `json:"departmentIds,omitempty"`
	Creator       string              `json:"creator"`
}

// FrozenGroup 是首步固化的分组引用：动态分组保存其规范化条件（内联），静态分组仍按成员子查询。
type FrozenGroup struct {
	Dynamic bool   `json:"dynamic"`
	Filter  string `json:"filter,omitempty"`
}

// FrozenQuery 是首步固化的查询条件（编译所需的全部输入）：后续步骤只按它编译，不再访问 iam 与分组的条件，导出中途修改动态
// 分组条件或部门树不影响本任务。
type FrozenQuery struct {
	Filter       string                    `json:"filter"`
	ProductIDs   map[string]uuid.UUID      `json:"productIds,omitempty"`
	Groups       map[uuid.UUID]FrozenGroup `json:"groups,omitempty"`
	Unrestricted bool                      `json:"unrestricted"`
	OrgIDs       []string                  `json:"orgIds,omitempty"`
	Creator      string                    `json:"creator,omitempty"`
}

// ExportCursor 是导出的键集游标（上一页最后一行的 created_at 与 id）。
type ExportCursor struct {
	CreatedAt time.Time `json:"createdAt"`
	ID        uuid.UUID `json:"id"`
}

// ExportCheckpoint 是导出任务步骤之间的进度。
type ExportCheckpoint struct {
	UploadID string `json:"uploadId"`
	// Upper 为首步开始时间：只导出 created_at 不晚于它的设备。
	Upper  time.Time     `json:"upper"`
	Total  int64         `json:"total"`
	Cursor *ExportCursor `json:"cursor,omitempty"`
	Rows   int64         `json:"rows"`
	Parts  []ExportPart  `json:"parts,omitempty"`
	// Done 为 true 表示已读完，下一步完成分片上传。
	Done  bool        `json:"done"`
	Query FrozenQuery `json:"query"`
}

// ExportResult 是导出任务的结果。
type ExportResult struct {
	RowCount int64     `json:"rowCount"`
	File     *TaskFile `json:"file,omitempty"`
}

// ExportResultOf 返回导出任务的结果。
func ExportResultOf(t *Task) (ExportResult, error) { return decodeJSON[ExportResult](t.Result) }

// ExportParamsOf 返回导出任务的参数。
func ExportParamsOf(t *Task) (ExportParams, error) { return decodeJSON[ExportParams](t.Params) }

// ExportCheckpointOf 返回导出任务的检查点。
func ExportCheckpointOf(t *Task) (ExportCheckpoint, error) {
	return decodeJSON[ExportCheckpoint](t.Checkpoint)
}

// CreateExport 创建导出任务（第 6.9 节）：DSL 不合法返回 *dsl.Error（service 映射为 field.filter）；按租户限流；保存规范化
// 条件与创建者的范围快照；同一事务内解析引用（分组不存在为 group_not_found）、写入任务行与首步消息、审计、活动任务数与当日
// 导出任务数。
func (uc *TaskUsecase) CreateExport(ctx context.Context, tenantID uuid.UUID, src string) (*Task, error) {
	p, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	filter, err := uc.d.Rules.ParseFilter(src)
	if err != nil {
		return nil, err
	}
	if err := uc.d.BatchLimiter.AllowN(ctx, tenantID, 1); err != nil {
		return nil, err
	}
	snap := SnapshotOf(p)
	params, err := json.Marshal(ExportParams{
		Filter: filter.String(), DataScope: snap.DataScope, DepartmentIDs: snap.DepartmentIDs, Creator: snap.Creator,
	})
	if err != nil {
		return nil, fmt.Errorf("device: 编码导出参数: %w", err)
	}
	t := &Task{ID: uc.d.IDs.New(), TenantID: tenantID, Kind: TaskKindExport, Params: params, CreatedBy: CreatedBy(ctx)}
	out, err := uc.create(ctx, t, func(ctx context.Context) error {
		_, err := ResolveDeviceFilter(ctx, uc.d.FilterRefs, tenantID, filter)
		return err
	})
	uc.d.Rules.countFilterRejection(err)
	return out, err
}

// filterInvalid 把被拒的 DSL 映射为任务的 error（INVALID_ARGUMENT，field.filter 为 "<rule> at <pos>"）。
func filterInvalid(de *dsl.Error) *errorx.Error {
	return InvalidField("filter", fmt.Sprintf("%s at %d", de.Rule, de.Pos)).WithMessage("检索条件不合法：" + de.Message)
}

// ExportStart 是 step 0 的 Prepare 结果；FailErr 非空时 Apply 使任务失败。
type ExportStart struct {
	Checkpoint ExportCheckpoint
	FailErr    error
}

// PrepareExportStart 以服务身份展开范围快照（iam 不可用时返回错误，按重投处理），在只读短事务内解析引用并计数（最多数到
// export.max_rows + 1），之后开始分片上传。条件引用的分组已删除、计数超过上限或语句超时时把原因放在 FailErr 中。
func (uc *TaskUsecase) PrepareExportStart(ctx context.Context, t *Task) (*ExportStart, error) {
	params, err := ExportParamsOf(t)
	if err != nil {
		return nil, err
	}
	upper := uc.now()
	snap := ScopeSnapshot{DataScope: params.DataScope, DepartmentIDs: params.DepartmentIDs, Creator: params.Creator}
	f, err := snap.Filter(t.TenantID)
	if err != nil {
		return nil, err
	}
	scope, err := uc.d.Scope.Resolve(ctx, f)
	if err != nil {
		return nil, err
	}
	parsed, err := ParseDeviceFilter(params.Filter)
	if err != nil {
		return nil, fmt.Errorf("device: 导出任务保存的条件无法解析: %w", err)
	}
	var (
		resolved *DeviceFilter
		total    int64
	)
	err = uc.d.Tx.InReadOnly(ctx, t.TenantID, func(ctx context.Context) error {
		if resolved, err = ResolveDeviceFilter(ctx, uc.d.FilterRefs, t.TenantID, parsed); err != nil {
			return err
		}
		total, err = uc.d.Exports.CountExport(ctx, t.TenantID,
			ExportQuery{Filter: resolved, Scope: scope, Upper: upper}, uc.d.Limits.ExportMaxRows)
		return err
	})
	if failErr, err := uc.exportQueryFailure(ctx, err); failErr != nil || err != nil {
		return &ExportStart{FailErr: failErr}, err
	}
	if total > int64(uc.d.Limits.ExportMaxRows) {
		return &ExportStart{FailErr: uc.exportLimit()}, nil
	}
	wctx, cancel := context.WithTimeout(ctx, uc.d.Limits.S3WriteBudget)
	defer cancel()
	uploadID, err := uc.d.Objects.StartExport(wctx, t.TenantID, t.ID)
	if err != nil {
		return nil, err
	}
	return &ExportStart{Checkpoint: ExportCheckpoint{
		UploadID: uploadID, Upper: upper, Total: total, Query: freeze(resolved, scope),
	}}, nil
}

// exportQueryFailure 区分导出查询的失败：被拒的 DSL（分组已删除）与语句超时是任务的永久失败（返回 failErr，超时计入
// iot_device_query_timeouts_total{op="export"}），其他错误按重投处理（返回 err）。
func (uc *TaskUsecase) exportQueryFailure(ctx context.Context, err error) (failErr, retry error) {
	var de *dsl.Error
	switch {
	case err == nil:
		return nil, nil
	case errors.As(err, &de):
		return filterInvalid(de), nil
	case StatementTimedOut(ctx, err):
		uc.d.Metrics.QueryTimedOut(QueryTimeoutExport)
		return ErrTimeout.WithCause(err), nil
	default:
		return nil, err
	}
}

// exportLimit 返回 DEVICE_EXPORT_LIMIT_EXCEEDED（metadata limit）。
func (uc *TaskUsecase) exportLimit() *errorx.Error {
	return ErrDeviceExportLimitExceeded.WithMetadata("limit", strconv.Itoa(uc.d.Limits.ExportMaxRows))
}

// freeze 固化解析完引用的条件与已展开的数据范围。
func freeze(f *DeviceFilter, scope authz.ScopeFilter) FrozenQuery {
	q := FrozenQuery{
		Filter: f.Canonical(), ProductIDs: f.ProductIDs, Unrestricted: scope.Unrestricted, OrgIDs: scope.OrgIDs,
		Creator: scope.CreatorID,
	}
	if len(f.Groups) > 0 {
		q.Groups = make(map[uuid.UUID]FrozenGroup, len(f.Groups))
		for id, g := range f.Groups {
			fg := FrozenGroup{Dynamic: g.Dynamic}
			if g.Dynamic {
				fg.Filter = g.Expr.String()
			}
			q.Groups[id] = fg
		}
	}
	return q
}

// thaw 按固化的输入重建条件与数据范围（不访问 iam 与分组表）。
func (q FrozenQuery) thaw(tenantID uuid.UUID) (*DeviceFilter, authz.ScopeFilter, error) {
	expr, err := ParseDeviceFilter(q.Filter)
	if err != nil {
		return nil, authz.ScopeFilter{}, fmt.Errorf("device: 固化的导出条件无法解析: %w", err)
	}
	f := &DeviceFilter{Expr: expr, ProductIDs: q.ProductIDs}
	if len(q.Groups) > 0 {
		f.Groups = make(map[uuid.UUID]FilterGroup, len(q.Groups))
		for id, g := range q.Groups {
			fg := FilterGroup{Dynamic: g.Dynamic}
			if g.Dynamic {
				if fg.Expr, err = ParseGroupFilter(g.Filter); err != nil || fg.Expr == nil {
					return nil, authz.ScopeFilter{}, fmt.Errorf("device: 固化的分组条件无法解析: %w", err)
				}
			}
			f.Groups[id] = fg
		}
	}
	scope := authz.ScopeFilter{
		TenantID: tenantID.String(), Unrestricted: q.Unrestricted, OrgIDs: q.OrgIDs, CreatorID: q.Creator,
	}
	return f, scope, nil
}

// ApplyExportStart 把固化的条件、计数、上界时间与 upload_id 写入检查点并推进。
func (uc *TaskUsecase) ApplyExportStart(_ context.Context, _ *Task, s *ExportStart, out StepOutcome) error {
	if s.FailErr != nil {
		return out.Fail(s.FailErr)
	}
	return uc.advanceExport(&s.Checkpoint, out)
}

// advanceExport 写入检查点与累计行数并推进；进度按已导出行数 / 首步计数，结束前至多 99。
func (uc *TaskUsecase) advanceExport(cp *ExportCheckpoint, out StepOutcome) error {
	rawCP, err := json.Marshal(cp)
	if err != nil {
		return fmt.Errorf("device: 编码导出检查点: %w", err)
	}
	rawRes, err := json.Marshal(ExportResult{RowCount: cp.Rows})
	if err != nil {
		return fmt.Errorf("device: 编码导出结果: %w", err)
	}
	progress := 0
	if cp.Total > 0 {
		progress = int(min(cp.Rows*100/cp.Total, 99))
	}
	return out.Advance(rawCP, rawRes, progress)
}

// ExportChunk 是分片步骤的 Prepare 结果：上传的分片（读到末尾且没有新内容时为 nil）、新的游标与行数。
type ExportChunk struct {
	Part    *ExportPart
	Cursor  *ExportCursor
	Rows    int64
	Done    bool
	FailErr error
}

// PrepareExportChunk 从游标起逐页读取（每页一个只读短事务、业务池），格式化并转义，直到缓冲达到 ExportPartBytes 或读完，
// 以下一个分片号上传（重做时以同一分片号覆盖）。第一个分片以表头开始。行数超过上限或语句超时时把原因放在 FailErr 中。
func (uc *TaskUsecase) PrepareExportChunk(ctx context.Context, t *Task) (*ExportChunk, error) {
	cp, err := ExportCheckpointOf(t)
	if err != nil {
		return nil, err
	}
	filter, scope, err := cp.Query.thaw(t.TenantID)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	w.UseCRLF = true
	if len(cp.Parts) == 0 {
		if err := w.Write(ExportHeader); err != nil {
			return nil, err
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return nil, err
		}
	}
	c := &ExportChunk{Cursor: cp.Cursor, Rows: cp.Rows}
	rctx, cancel := context.WithTimeout(ctx, uc.d.Limits.S3ReadBudget)
	defer cancel()
	for buf.Len() < ExportPartBytes && !c.Done {
		q := ExportQuery{Filter: filter, Scope: scope, Upper: cp.Upper, Limit: ExportPageSize}
		if c.Cursor != nil {
			q.After = &DeviceCursor{CreatedAt: c.Cursor.CreatedAt, ID: c.Cursor.ID}
		}
		if failErr, err := uc.appendExportPage(rctx, t.TenantID, q, w, c); failErr != nil || err != nil {
			return &ExportChunk{FailErr: failErr}, err
		}
	}
	if buf.Len() == 0 {
		return c, nil
	}
	wctx, wcancel := context.WithTimeout(ctx, uc.d.Limits.S3WriteBudget)
	defer wcancel()
	number := int32(len(cp.Parts) + 1) //nolint:gosec // 分片数远小于 S3 的 10000 上限
	part, err := uc.d.Objects.UploadExportPart(wctx, t.TenantID, t.ID, cp.UploadID, number, buf.Bytes())
	if err != nil {
		return nil, err
	}
	c.Part = &part
	return c, nil
}

// appendExportPage 在只读短事务内读取一页，格式化追加到 w（同一分片复用 csv.Writer），并更新 c 的游标、行数与是否读完。
// 语句超时、被拒的条件与超过行数上限返回 failErr（任务失败），其他错误返回 err（按重投处理）。
func (uc *TaskUsecase) appendExportPage(ctx context.Context, tenantID uuid.UUID, q ExportQuery, w *csv.Writer,
	c *ExportChunk,
) (failErr, err error) {
	var page []*Device
	err = uc.d.Tx.InReadOnly(ctx, tenantID, func(ctx context.Context) error {
		var err error
		page, err = uc.d.Exports.ListExport(ctx, tenantID, q)
		return err
	})
	if failErr, err := uc.exportQueryFailure(ctx, err); failErr != nil || err != nil {
		return failErr, err
	}
	for _, d := range page {
		if err := w.Write(ExportRecord(d)); err != nil {
			return nil, err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, err
	}
	c.Rows += int64(len(page))
	if c.Rows > int64(uc.d.Limits.ExportMaxRows) {
		return uc.exportLimit(), nil
	}
	if n := len(page); n > 0 {
		c.Cursor = &ExportCursor{CreatedAt: page[n-1].CreatedAt, ID: page[n-1].ID}
	}
	c.Done = len(page) < ExportPageSize
	return nil, nil
}

// ApplyExportChunk 记录分片、游标与已导出行数并推进（读完时下一步完成分片上传）。
func (uc *TaskUsecase) ApplyExportChunk(_ context.Context, t *Task, c *ExportChunk, out StepOutcome) error {
	if c.FailErr != nil {
		return out.Fail(c.FailErr)
	}
	cp, err := ExportCheckpointOf(t)
	if err != nil {
		return err
	}
	if c.Part != nil {
		cp.Parts = append(cp.Parts, *c.Part)
	}
	cp.Cursor, cp.Rows, cp.Done = c.Cursor, c.Rows, c.Done
	return uc.advanceExport(&cp, out)
}

// ExportDone 是最后一步的 Prepare 结果。
type ExportDone struct {
	File TaskFile
	Rows int64
}

// PrepareExportComplete 完成分片上传；重做时分片上传已不存在（已完成），以对象大小与分片合计一致确认完成。
func (uc *TaskUsecase) PrepareExportComplete(ctx context.Context, t *Task) (*ExportDone, error) {
	cp, err := ExportCheckpointOf(t)
	if err != nil {
		return nil, err
	}
	var size int64
	for _, p := range cp.Parts {
		size += p.Size
	}
	wctx, cancel := context.WithTimeout(ctx, uc.d.Limits.S3WriteBudget)
	defer cancel()
	key, err := uc.d.Objects.CompleteExport(wctx, t.TenantID, t.ID, cp.UploadID, cp.Parts)
	if errors.Is(err, ErrObjectNotFound) {
		var got int64
		key, got, err = uc.d.Objects.StatExport(wctx, t.TenantID, t.ID)
		if err == nil && got != size {
			err = fmt.Errorf("device: 导出文件大小 %d 与分片合计 %d 不一致", got, size)
		}
	}
	if err != nil {
		return nil, err
	}
	return &ExportDone{File: TaskFile{Key: key, SizeBytes: size}, Rows: cp.Rows}, nil
}

// ApplyExportComplete 写入结果（行数与文件）并使任务成功。
func (uc *TaskUsecase) ApplyExportComplete(_ context.Context, _ *Task, d *ExportDone, out StepOutcome) error {
	raw, err := json.Marshal(ExportResult{RowCount: d.Rows, File: &d.File})
	if err != nil {
		return fmt.Errorf("device: 编码导出结果: %w", err)
	}
	return out.Succeed(raw)
}
