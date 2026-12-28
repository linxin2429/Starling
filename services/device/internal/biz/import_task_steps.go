package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 导入任务的步骤（设计第 6.8 节，ADR-0036 的事务步骤）：每步分为事务外的 Prepare（读取对象、读取暂存行、加密密钥、写明细文件，
// 可重做）与事务内的 Apply（由 pkg/lro 在锁住任务行、核对状态与步骤号之后调用，ctx 带业务池事务）。
//
//   - step 0：读取并解析源文件，批量写入暂存行（pending / invalid）；文件整体不合法时直接失败（不生成明细）。
//   - step n：至多 ImportBatchSize 个 pending 行建设备；墓碑与配额不足以 Finish(failed) 排入收尾，全部处理完以
//     Finish(succeeded) 排入收尾。
//   - 收尾：写出 failures.csv 与 result.csv，pending 行计为 NOT_PROCESSED，结果按暂存行重新统计（任何终态都有计数）。

// ImportBatchSize 是导入每步处理的 pending 行数上限。
const ImportBatchSize = 500

// maxDeleteSourceBudget 是尽力删除导入源文件的独立时限上限：避免对象存储无响应时耗尽步骤的 HandlerTimeout。
const maxDeleteSourceBudget = 5 * time.Second

// ImportParsed 是 step 0 的 Prepare 结果：解析出的行，或文件整体不合法的原因。
type ImportParsed struct {
	Rows    []ImportRow
	FileErr error
}

// PrepareImportParse 读取并解析源文件（≤ import.max_bytes）。源文件不存在或文件整体不合法时把原因放在 FileErr 中（Apply
// 以它使任务失败）；对象存储不可用时返回错误（按重投处理）。
func (uc *TaskUsecase) PrepareImportParse(ctx context.Context, t *Task) (*ImportParsed, error) {
	params, err := ImportParamsOf(t)
	if err != nil {
		return nil, err
	}
	rctx, cancel := context.WithTimeout(ctx, uc.d.Limits.S3ReadBudget)
	defer cancel()
	data, err := uc.d.Objects.ReadUpload(rctx, t.TenantID, params.UploadID, uc.d.Limits.ImportMaxBytes)
	switch {
	case errors.Is(err, ErrObjectNotFound):
		return &ImportParsed{FileErr: FileInvalid(FileRuleUploadNotFound, 0)}, nil
	case errors.Is(err, ErrObjectTooLarge):
		return &ImportParsed{FileErr: FileInvalid(FileRuleTooLarge, 0)}, nil
	case err != nil:
		return nil, err
	}
	rows, err := ParseImportFile(data, uc.d.Limits.ImportMaxRows)
	if err != nil {
		return &ImportParsed{FileErr: err}, nil
	}
	return &ImportParsed{Rows: rows}, nil
}

// ApplyImportParse 写入暂存行并累计总行数与不合法行数；没有 pending 行时直接排入收尾（目标成功）。
func (uc *TaskUsecase) ApplyImportParse(ctx context.Context, t *Task, p *ImportParsed, out StepOutcome) error {
	if p.FileErr != nil {
		return out.Fail(p.FileErr)
	}
	if len(p.Rows) > 0 {
		if err := uc.d.Rows.InsertRows(ctx, t.TenantID, t.ID, p.Rows); err != nil {
			return err
		}
	}
	res := ImportResult{TotalRows: len(p.Rows)}
	for i := range p.Rows {
		if p.Rows[i].Status != ImportRowPending {
			res.FailedCount++
		}
	}
	if res.FailedCount == res.TotalRows {
		return uc.finishImport(TaskSucceeded, res, out, nil)
	}
	return uc.advanceImport(res, out)
}

// importProgress 计算导入任务的进度百分比（结束前至多 99）。
func importProgress(res ImportResult) int {
	if res.TotalRows <= 0 {
		return 0
	}
	return min((res.CreatedCount+res.FailedCount)*100/res.TotalRows, 99)
}

// advanceImport 推进到下一步并写入累计结果与进度（结束前至多 99）。
func (uc *TaskUsecase) advanceImport(res ImportResult, out StepOutcome) error {
	raw, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("device: 编码导入结果: %w", err)
	}
	return out.Advance(nil, raw, importProgress(res))
}

// finishImport 写入累计结果与进度并排入收尾步骤，避免收尾失败或被清理时丢失已提交批次的计数。
func (uc *TaskUsecase) finishImport(to TaskState, res ImportResult, out StepOutcome, cause error) error {
	raw, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("device: 编码导入结果: %w", err)
	}
	return out.Finish(to, raw, importProgress(res), cause)
}

// DeleteImportSource 删除导入的源文件（首步之后的下一步在事务外调用；不存在时成功）。失败只由调用方记录，生命周期兜底。
// 使用较短的独立时限，避免对象存储无响应时耗尽步骤的 HandlerTimeout。
func (uc *TaskUsecase) DeleteImportSource(ctx context.Context, t *Task) error {
	params, err := ImportParamsOf(t)
	if err != nil {
		return err
	}
	dctx, cancel := context.WithTimeout(ctx, min(uc.d.Limits.S3WriteBudget, maxDeleteSourceBudget))
	defer cancel()
	return uc.d.Objects.DeleteUpload(dctx, t.TenantID, params.UploadID)
}

// ImportBatch 是 step n 的 Prepare 结果：本批 pending 行与对应的设备（预生成的 ID）、加密后的密钥。
type ImportBatch struct {
	Rows    []ImportRow
	Devices []*Device
	Sealed  []SealedSecret
}

// PrepareImportBatch 读取本批 pending 行（只读短事务），预生成设备 ID 并在事务外生成、加密密钥（KMS 不可用返回 UNAVAILABLE，
// 按重投处理）。设备的 created_by 为任务创建者，部门为任务参数。
func (uc *TaskUsecase) PrepareImportBatch(ctx context.Context, t *Task) (*ImportBatch, error) {
	params, err := ImportParamsOf(t)
	if err != nil {
		return nil, err
	}
	b := &ImportBatch{}
	err = uc.d.Tx.InReadOnly(ctx, t.TenantID, func(ctx context.Context) error {
		b.Rows, err = uc.d.Rows.PendingRows(ctx, t.TenantID, t.ID, ImportBatchSize)
		return err
	})
	if err != nil {
		return nil, err
	}
	b.Devices = make([]*Device, len(b.Rows))
	b.Sealed = make([]SealedSecret, len(b.Rows))
	for i := range b.Rows {
		settings := b.Rows[i].Settings
		settings.OrgID = params.DepartmentID
		b.Devices[i] = &Device{
			ID: uc.d.IDs.New(), TenantID: t.TenantID, ProductID: params.ProductID, ProductKey: params.ProductKey,
			Name: b.Rows[i].DeviceName, DeviceSettings: settings, Enabled: true, CredentialRevision: 1, Revision: 1,
			CreatedBy: t.CreatedBy, UpdatedBy: t.CreatedBy,
		}
		if b.Sealed[i], err = uc.d.Secrets.Seal(ctx, t.TenantID, b.Devices[i].ID, uc.d.Secrets.Generate()); err != nil {
			return nil, ErrUnavailable.WithCause(err)
		}
	}
	return b, nil
}

// ApplyImportBatch 在步骤事务内建设备（第 6.8 节）：产品状态行 FOR SHARE（墓碑：本批与其余 pending 行失败，排入收尾、目标
// 失败）→ 保存点内多行 INSERT 与设备数配额（不足：回滚到保存点，本批行失败，排入收尾、目标失败）→ 回填行状态（未写入的行
// 与已有设备重名）、事件与审计（操作者为任务创建者）；还有 pending 行时推进，否则排入收尾、目标成功。
func (uc *TaskUsecase) ApplyImportBatch(ctx context.Context, t *Task, b *ImportBatch, out StepOutcome) error {
	params, err := ImportParamsOf(t)
	if err != nil {
		return err
	}
	res, err := ImportResultOf(t)
	if err != nil {
		return err
	}
	if len(b.Rows) == 0 {
		return uc.finishImport(TaskSucceeded, res, out, nil)
	}
	tombstoned, err := uc.d.ProductStates.ShareProduct(ctx, t.TenantID, params.ProductID, params.ProductKey)
	if err != nil {
		return err
	}
	if tombstoned {
		return uc.failBatch(ctx, t, b, res, true, out,
			ErrDeviceProductNotFound.WithMetadata("product", productName(params.ProductID)))
	}
	var created []*Device
	err = uc.d.Savepoints.InSavepoint(ctx, func(ctx context.Context) error {
		var err error
		if created, err = uc.d.Devices.InsertDevices(ctx, b.Devices, b.Sealed); err != nil || len(created) == 0 {
			return err
		}
		return uc.d.DeviceUsage.AddDevices(ctx, t.TenantID, len(created), uc.d.Limits.DevicesPerTenant)
	})
	if errors.Is(err, ErrQuotaExceeded) {
		return uc.failBatch(ctx, t, b, res, false, out, QuotaExceeded(QuotaDevicesPerTenant))
	}
	if err != nil {
		return err
	}
	if err := uc.recordCreated(ctx, t.TenantID, params.Actor, b, created); err != nil {
		return err
	}
	res.CreatedCount += len(created)
	res.FailedCount += len(b.Rows) - len(created)
	if res.CreatedCount+res.FailedCount >= res.TotalRows {
		return uc.finishImport(TaskSucceeded, res, out, nil)
	}
	return uc.advanceImport(res, out)
}

// failBatch 把本批行（rest 为 true 时连同其余 pending 行）标为失败（原因取 cause 的 reason），写入累计结果并以 cause 排入
// 收尾、目标失败。
func (uc *TaskUsecase) failBatch(ctx context.Context, t *Task, b *ImportBatch, res ImportResult, rest bool,
	out StepOutcome, cause *errorx.Error,
) error {
	rowIDs := make([]uuid.UUID, len(b.Rows))
	for i := range b.Rows {
		rowIDs[i] = b.Rows[i].ID
	}
	if err := uc.d.Rows.MarkFailed(ctx, t.TenantID, rowIDs, cause.Reason(), ""); err != nil {
		return err
	}
	res.FailedCount += len(b.Rows)
	if rest {
		n, err := uc.d.Rows.FailPending(ctx, t.TenantID, t.ID, cause.Reason(), "")
		if err != nil {
			return err
		}
		res.FailedCount += n
	}
	return uc.finishImport(TaskFailed, res, out, cause)
}

// recordCreated 回填本批行的状态（写入的为 created，其余与已有设备重名），并为写入的设备发布 device.changed（CHANGE_CREATED）
// 与写审计 created（操作者为任务创建者）。
func (uc *TaskUsecase) recordCreated(ctx context.Context, tenantID uuid.UUID, actor ActorSnapshot, b *ImportBatch,
	created []*Device,
) error {
	inserted := make(map[uuid.UUID]bool, len(created))
	for _, d := range created {
		inserted[d.ID] = true
	}
	ok := make(map[uuid.UUID]uuid.UUID, len(created))
	var dup []uuid.UUID
	for i := range b.Rows {
		if inserted[b.Devices[i].ID] {
			ok[b.Rows[i].ID] = b.Devices[i].ID
		} else {
			dup = append(dup, b.Rows[i].ID)
		}
	}
	if len(ok) > 0 {
		if err := uc.d.Rows.MarkCreated(ctx, tenantID, ok); err != nil {
			return err
		}
	}
	if len(dup) > 0 {
		if err := uc.d.Rows.MarkFailed(ctx, tenantID, dup, RowReasonDuplicated, ""); err != nil {
			return err
		}
	}
	if len(created) == 0 {
		return nil
	}
	if err := recordDevices(ctx, uc.d.Journal, tenantID, created, true); err != nil {
		return err
	}
	by := actor.actor()
	events := make([]Event, 0, len(created))
	entries := make([]AuditEntry, 0, len(created))
	for _, d := range created {
		ev := changedEvent(d, ChangeCreated)
		ev.Actor = by
		events = append(events, ev)
		entry := deviceAudit(d, "created")
		entry.New, entry.Actor = d, by
		entries = append(entries, entry)
	}
	if err := uc.d.Events.Publish(ctx, events...); err != nil {
		return err
	}
	return uc.d.Auditor.Record(ctx, entries...)
}

// ImportFinal 是收尾步骤的 Prepare 结果：按暂存行统计的最终计数与写出的明细文件。
type ImportFinal struct {
	Result ImportResult
}

// PrepareImportFinal 读取全部暂存行（只读短事务），写出 failures.csv（pending 行为 NOT_PROCESSED）与 result.csv（只在有对应
// 的行时写出），并按行重新统计计数。重做时覆盖同名对象。
func (uc *TaskUsecase) PrepareImportFinal(ctx context.Context, t *Task) (*ImportFinal, error) {
	var rows []ImportRow
	err := uc.d.Tx.InReadOnly(ctx, t.TenantID, func(ctx context.Context) error {
		var err error
		rows, err = uc.d.Rows.Rows(ctx, t.TenantID, t.ID)
		return err
	})
	if err != nil {
		return nil, err
	}
	res := ImportResult{TotalRows: len(rows)}
	for i := range rows {
		if rows[i].Status == ImportRowCreated {
			res.CreatedCount++
		}
	}
	res.FailedCount = res.TotalRows - res.CreatedCount
	failures, result, err := ImportFiles(rows)
	if err != nil {
		return nil, fmt.Errorf("device: 生成导入明细: %w", err)
	}
	wctx, cancel := context.WithTimeout(ctx, uc.d.Limits.S3WriteBudget)
	defer cancel()
	put := func(name TaskFileName, data []byte) (*TaskFile, error) {
		if data == nil {
			return nil, nil
		}
		key, err := uc.d.Objects.PutImportFile(wctx, t.TenantID, t.ID, name, data)
		if err != nil {
			return nil, err
		}
		return &TaskFile{Key: key, SizeBytes: int64(len(data))}, nil
	}
	if res.FailureFile, err = put(TaskFileFailures, failures); err != nil {
		return nil, err
	}
	if res.ResultFile, err = put(TaskFileResult, result); err != nil {
		return nil, err
	}
	return &ImportFinal{Result: res}, nil
}

// ApplyImportFinal 把剩余的 pending 行置为 failed（NOT_PROCESSED）并写入最终结果；框架随后把任务置为目标终态，终态钩子删除
// 暂存行。
func (uc *TaskUsecase) ApplyImportFinal(ctx context.Context, t *Task, f *ImportFinal, out StepOutcome) error {
	if _, err := uc.d.Rows.FailPending(ctx, t.TenantID, t.ID, RowReasonNotProcessed, ""); err != nil {
		return err
	}
	raw, err := json.Marshal(f.Result)
	if err != nil {
		return fmt.Errorf("device: 编码导入结果: %w", err)
	}
	return out.Succeed(raw)
}
