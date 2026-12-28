package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 导入导出任务的用例（设计第 6.8～6.10 节，ADR-0036）：上传地址、创建、读取、列表、取消与签发下载地址由本文件实现，两类任务
// 共用；导入的步骤见 import_task_steps.go，导出的创建与步骤见 export_task.go。任务行、配额计数、首步消息与审计同事务写入；
// 外部调用（product、iam、对象存储、KMS）都在事务之外（PG-43）。

// TaskFileLifetime 是 iot-exports 的对象生命周期（7 天，ADR-0013）：结果文件的 expire_time 为结束时间加上它，过期按它判定，
// 不访问对象存储（第 6.9 节）。
const TaskFileLifetime = 7 * 24 * time.Hour

// 步骤内 S3 调用的截止时间（第 13 节）：读取源文件或分页读取 ≤ 15s、上传 ≤ 25s，合计小于 HandlerTimeout（45s），
// S3 慢响应因此以 UNAVAILABLE 结束而不是处理超时。
const (
	DefaultS3ReadBudget  = 15 * time.Second
	DefaultS3WriteBudget = 25 * time.Second
)

// 任务资源（第 9.1 节）。
const (
	ImportTaskCollection   = "deviceImportTasks"
	ExportTaskCollection   = "deviceExportTasks"
	ImportTaskResourceType = "device.iot/DeviceImportTask"
	ExportTaskResourceType = "device.iot/DeviceExportTask"
)

// 审计实体与动作（D17、第 8.3 节）。
const (
	auditEntityImportTask   = "device_import_task"
	auditEntityExportTask   = "device_export_task"
	auditEntityImportUpload = "device_import_upload"
	auditEntityTask         = "device_task"
	// importUploadResourceType 与 taskResourceType 是上传地址与任务清理审计的资源类型（不是 API 资源）。
	importUploadResourceType = "device.iot/DeviceImportUpload"
	taskResourceType         = "device.iot/DeviceTask"
)

// TaskResourceName 返回任务资源名（deviceImportTasks/{id} 或 deviceExportTasks/{id}）。
func TaskResourceName(kind TaskKind, id uuid.UUID) string {
	if kind == TaskKindExport {
		return ExportTaskCollection + "/" + id.String()
	}
	return ImportTaskCollection + "/" + id.String()
}

// TaskNotFound 返回任务不可见的错误（DEVICE_IMPORT_TASK_NOT_FOUND / DEVICE_EXPORT_TASK_NOT_FOUND，metadata 为资源名）。
func TaskNotFound(kind TaskKind, id uuid.UUID) *errorx.Error {
	if kind == TaskKindExport {
		return ErrDeviceExportTaskNotFound.WithMetadata("device_export_task", TaskResourceName(kind, id))
	}
	return ErrDeviceImportTaskNotFound.WithMetadata("device_import_task", TaskResourceName(kind, id))
}

// TaskFinished 返回 DEVICE_TASK_FINISHED（metadata state 为终态或收尾的目标终态）。
func TaskFinished(state TaskState) *errorx.Error {
	return ErrDeviceTaskFinished.WithMetadata("state", state.APIName())
}

// 文件不可下载的 rule（DEVICE_TASK_FILE_UNAVAILABLE 的 metadata rule，第 6.10 节）。
const (
	FileRuleNotReady = "not_ready"
	FileRuleAbsent   = "absent"
	FileRuleExpired  = "expired"
)

// ActorSnapshot 是任务创建者的快照（任务参数）：导入建设备的审计与事件以它为操作者（第 6.8 节）。
type ActorSnapshot struct {
	Type        principal.Type `json:"type"`
	ID          string         `json:"id"`
	DisplayName string         `json:"displayName,omitempty"`
	TenantID    string         `json:"tenantId,omitempty"`
	SessionID   string         `json:"sessionId,omitempty"`
}

// snapshotActor 返回主体 p 的操作者快照（操作者租户取 htid，代租户时为平台租户）。
func snapshotActor(p *principal.Principal) ActorSnapshot {
	return ActorSnapshot{
		Type: p.Type, ID: p.ID, DisplayName: p.Name, TenantID: p.ActorTenantID(), SessionID: p.SessionID,
	}
}

// actor 返回审计与事件的操作者。
func (a ActorSnapshot) actor() *Actor {
	return &Actor{Type: a.Type, ID: a.ID, DisplayName: a.DisplayName, TenantID: a.TenantID, SessionID: a.SessionID}
}

// TaskFile 是结果文件的对象键与大小（任务结果中记录，不含 URL）。
type TaskFile struct {
	Key       string `json:"key"`
	SizeBytes int64  `json:"sizeBytes"`
}

// ImportParams 是导入任务的参数（创建后不变）。
type ImportParams struct {
	ProductID  uuid.UUID `json:"productId"`
	ProductKey string    `json:"productKey"`
	// DepartmentID 为导入设备的部门；uuid.Nil 表示不指定。
	DepartmentID uuid.UUID     `json:"departmentId"`
	UploadID     uuid.UUID     `json:"uploadId"`
	Actor        ActorSnapshot `json:"actor"`
}

// ImportResult 是导入任务的累计结果。
type ImportResult struct {
	TotalRows    int       `json:"totalRows"`
	CreatedCount int       `json:"createdCount"`
	FailedCount  int       `json:"failedCount"`
	FailureFile  *TaskFile `json:"failureFile,omitempty"`
	ResultFile   *TaskFile `json:"resultFile,omitempty"`
}

// decodeJSON 解析任务的 JSON 字段（空值为零值）。
func decodeJSON[T any](raw []byte) (T, error) {
	var v T
	if len(raw) == 0 {
		return v, nil
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, fmt.Errorf("device: 解析任务字段 %T: %w", v, err)
	}
	return v, nil
}

// ImportResultOf 返回导入任务的结果。
func ImportResultOf(t *Task) (ImportResult, error) { return decodeJSON[ImportResult](t.Result) }

// ImportParamsOf 返回导入任务的参数。
func ImportParamsOf(t *Task) (ImportParams, error) { return decodeJSON[ImportParams](t.Params) }

// TaskLimits 是任务用例的部署级限额（第 11 节）。
type TaskLimits struct {
	// ActiveTasks 为每租户活动任务上限；UploadsPerDay、ExportsPerDay 为每日签发的上传地址与导出任务上限。
	ActiveTasks, UploadsPerDay, ExportsPerDay int
	// ImportMaxRows、ImportMaxBytes 为导入文件的行数与字节数上限；ExportMaxRows 为导出行数上限。
	ImportMaxRows  int
	ImportMaxBytes int64
	ExportMaxRows  int
	// DevicesPerTenant 为设备数配额（导入建设备）。
	DevicesPerTenant int
	// URLTTL 为预签名 URL 的有效期。
	URLTTL time.Duration
	// S3ReadBudget、S3WriteBudget 为步骤内 S3 读取与上传的截止时间（零值取 DefaultS3ReadBudget、DefaultS3WriteBudget）。
	S3ReadBudget, S3WriteBudget time.Duration
}

// TaskDeps 是任务用例的依赖（全部绑定业务池；导出的读取使用 device-task-export 的连接预算，第 6.9 节）。
type TaskDeps struct {
	Journal       ScopeJournal
	Tx            Transactor
	Tasks         TaskStore
	Usage         TaskUsageRepo
	DeviceUsage   UsageRepo
	Rows          ImportRowRepo
	Savepoints    Savepointer
	Objects       TaskObjects
	Exports       ExportQueryRepo
	FilterRefs    FilterRefRepo
	Devices       DeviceRepo
	ProductStates ProductStateRepo
	Secrets       DeviceSecrets
	Events        EventPublisher
	Auditor       Auditor
	Scope         ScopeResolver
	Clock         Clock
	IDs           IDGenerator
	// BatchLimiter 为按租户的批量类限流（生成上传地址、创建导入与导出任务，每次扣 1）。
	BatchLimiter RateLimiter
	Metrics      DeviceMetrics
	// Rules 提供与建设备相同的产品（含节点类型）、部门与 DSL 规则。
	Rules  *DeviceUsecase
	Limits TaskLimits
}

// TaskUsecase 实现 DeviceImportTaskService、DeviceExportTaskService 与两个任务执行者的业务规则。
type TaskUsecase struct{ d TaskDeps }

// NewTaskUsecase 创建任务用例。
func NewTaskUsecase(d TaskDeps) *TaskUsecase {
	if d.Limits.S3ReadBudget <= 0 {
		d.Limits.S3ReadBudget = DefaultS3ReadBudget
	}
	if d.Limits.S3WriteBudget <= 0 {
		d.Limits.S3WriteBudget = DefaultS3WriteBudget
	}
	return &TaskUsecase{d: d}
}

// now 返回当前时间（UTC，截断到 PostgreSQL 的微秒精度）。
func (uc *TaskUsecase) now() time.Time { return uc.d.Clock.Now().UTC().Truncate(time.Microsecond) }

// utcDay 返回 t 所在的 UTC 日（零点）。
func utcDay(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// caller 返回调用主体（对外方法必有主体）。
func caller(ctx context.Context) (*principal.Principal, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	return p, nil
}

// UploadGrant 是生成上传地址的结果。
type UploadGrant struct {
	UploadID uuid.UUID
	URL      PresignedURL
}

// ImportUploadAudit 是 device_import_upload.upload_url_generated 审计的新值（不含 URL）。
type ImportUploadAudit struct {
	UploadID      uuid.UUID
	ContentLength int64
	ExpireTime    time.Time
}

// GenerateUploadURL 签发导入源文件的上传地址（第 6.8 节）：大小超过 import.max_bytes 返回 DEVICE_IMPORT_FILE_INVALID
// （rule=too_large）；按租户限流；当日上传数 + 1 与审计同事务（不含 URL）后返回。签发者（调用方的 created_by）签入
// x-amz-meta-creator，创建任务时核对。
func (uc *TaskUsecase) GenerateUploadURL(ctx context.Context, tenantID uuid.UUID, size int64) (*UploadGrant, error) {
	if size > uc.d.Limits.ImportMaxBytes {
		return nil, FileInvalid(FileRuleTooLarge, 0)
	}
	if _, err := caller(ctx); err != nil {
		return nil, err
	}
	if err := uc.d.BatchLimiter.AllowN(ctx, tenantID, 1); err != nil {
		return nil, err
	}
	out := &UploadGrant{UploadID: uc.d.IDs.New()}
	var err error
	out.URL, err = uc.d.Objects.PresignUpload(ctx, tenantID, out.UploadID, size, CreatedBy(ctx), uc.d.Limits.URLTTL)
	if err != nil {
		return nil, err
	}
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		if err := uc.d.Auditor.Record(ctx, AuditEntry{
			TenantID: tenantID, Entity: auditEntityImportUpload, Action: "upload_url_generated",
			ResourceType: importUploadResourceType,
			New:          &ImportUploadAudit{UploadID: out.UploadID, ContentLength: size, ExpireTime: out.URL.Expires},
		}); err != nil {
			return err
		}
		return uc.d.Usage.AddImportUpload(ctx, tenantID, utcDay(uc.now()), uc.d.Limits.UploadsPerDay)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CreateImportInput 是创建导入任务的输入。
type CreateImportInput struct {
	TenantID  uuid.UUID
	ProductID uuid.UUID
	// OrgID 为导入设备的部门；uuid.Nil 表示不指定。
	OrgID    uuid.UUID
	UploadID uuid.UUID
}

// CreateImport 创建导入任务（第 6.8 节）：按租户限流；产品（含节点类型）与部门按建设备的规则校验；HEAD 核对上传对象存在、
// 由调用方签发且不超过大小上限（前两者不区分，rule=upload_not_found）；任务行、首步消息、审计与活动任务数同事务写入。
func (uc *TaskUsecase) CreateImport(ctx context.Context, in CreateImportInput) (*Task, error) {
	p, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.d.BatchLimiter.AllowN(ctx, in.TenantID, 1); err != nil {
		return nil, err
	}
	product, err := uc.d.Rules.registrableProduct(ctx, in.TenantID, in.ProductID)
	if err != nil {
		return nil, err
	}
	scope, err := uc.d.Rules.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.d.Rules.checkDepartment(ctx, in.TenantID, scope, in.OrgID); err != nil {
		return nil, err
	}
	creator := CreatedBy(ctx)
	info, err := uc.d.Objects.StatUpload(ctx, in.TenantID, in.UploadID)
	switch {
	case errors.Is(err, ErrObjectNotFound):
		return nil, FileInvalid(FileRuleUploadNotFound, 0)
	case err != nil:
		return nil, err
	case info.Creator != creator:
		return nil, FileInvalid(FileRuleUploadNotFound, 0)
	case info.Size > uc.d.Limits.ImportMaxBytes:
		return nil, FileInvalid(FileRuleTooLarge, 0)
	}
	params, err := json.Marshal(ImportParams{
		ProductID: product.ID, ProductKey: product.ProductKey, DepartmentID: in.OrgID, UploadID: in.UploadID,
		Actor: snapshotActor(p),
	})
	if err != nil {
		return nil, fmt.Errorf("device: 编码导入参数: %w", err)
	}
	return uc.create(ctx, &Task{
		ID: uc.d.IDs.New(), TenantID: in.TenantID, Kind: TaskKindImport, Params: params, CreatedBy: creator,
	}, nil)
}

// create 在一个事务内执行 check（可为 nil；导出在其中解析条件的引用），写入任务行与首步消息、审计 created，最后更新用量行：
// 活动任务数 + 1，导出另有当日导出任务数 + 1。
func (uc *TaskUsecase) create(ctx context.Context, t *Task, check func(ctx context.Context) error) (*Task, error) {
	err := uc.d.Tx.InTx(ctx, t.TenantID, func(ctx context.Context) error {
		if check != nil {
			if err := check(ctx); err != nil {
				return err
			}
		}
		if err := uc.d.Tasks.Create(ctx, t); err != nil {
			return err
		}
		entry := taskAudit(t, "created")
		entry.New = t
		if err := uc.d.Auditor.Record(ctx, entry); err != nil {
			return err
		}
		if err := uc.d.Usage.AddActiveTask(ctx, t.TenantID, uc.d.Limits.ActiveTasks); err != nil {
			return err
		}
		if t.Kind == TaskKindExport {
			return uc.d.Usage.AddExportTask(ctx, t.TenantID, utcDay(uc.now()), uc.d.Limits.ExportsPerDay)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return t, nil
}

// taskAudit 返回任务审计条目的骨架。
func taskAudit(t *Task, action string) AuditEntry {
	entity, rt := auditEntityImportTask, ImportTaskResourceType
	if t.Kind == TaskKindExport {
		entity, rt = auditEntityExportTask, ExportTaskResourceType
	}
	return AuditEntry{
		TenantID: t.TenantID, Entity: entity, Action: action, ResourceType: rt,
		ResourceName: TaskResourceName(t.Kind, t.ID),
	}
}

// taskScope 返回调用方的任务可见范围：全部数据范围可见租户内全部任务，否则只可见 creator 创建的任务（第 6.10 节）。
func taskScope(ctx context.Context) (authz.ScopeFilter, string, error) {
	scope, err := ScopeFrom(ctx)
	if err != nil {
		return authz.ScopeFilter{}, "", err
	}
	return scope, CreatedBy(ctx), nil
}

// visibleTask 在业务池事务内读取对调用方可见的任务；不可见与不存在一样返回 *_TASK_NOT_FOUND。
func (uc *TaskUsecase) visibleTask(ctx context.Context, kind TaskKind, tenantID, id uuid.UUID,
	scope authz.ScopeFilter, creator string,
) (*Task, error) {
	t, err := uc.d.Tasks.Get(ctx, kind, tenantID, id)
	if err != nil {
		return nil, err
	}
	if !TaskVisible(scope, creator, t.CreatedBy) {
		return nil, TaskNotFound(kind, id)
	}
	return t, nil
}

// GetTask 读取对调用方可见的任务。
func (uc *TaskUsecase) GetTask(ctx context.Context, kind TaskKind, tenantID, id uuid.UUID) (*Task, error) {
	scope, creator, err := taskScope(ctx)
	if err != nil {
		return nil, err
	}
	var out *Task
	err = uc.d.Tx.InReadOnly(ctx, tenantID, func(ctx context.Context) error {
		out, err = uc.visibleTask(ctx, kind, tenantID, id, scope, creator)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// TaskList 是任务列表的结果。
type TaskList struct {
	Tasks []*Task
	Total int64
}

// ListTasks 按创建时间倒序列出调用方可见的任务（第 6.10 节：非全部数据范围的调用方只列出自己创建的任务）。
func (uc *TaskUsecase) ListTasks(ctx context.Context, kind TaskKind, tenantID uuid.UUID,
	filter []listing.FilterCondition, page listing.Page,
) (*TaskList, error) {
	scope, creator, err := taskScope(ctx)
	if err != nil {
		return nil, err
	}
	q := TaskListQuery{Filter: filter, Page: page}
	if !scope.Unrestricted {
		q.Creator = creator
	}
	out := &TaskList{}
	err = uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		if out.Tasks, err = uc.d.Tasks.List(ctx, kind, tenantID, q); err != nil {
			return err
		}
		out.Total, err = uc.d.Tasks.Count(ctx, kind, tenantID, q)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CancelTask 取消任务（第 6.8、6.10 节）：排队中直接取消，运行中设置取消标记（由执行者在下一步的事务内处理）；已请求取消
// 或已取消时返回当前任务、不写审计；已成功、已失败或收尾目标为二者之一时返回 DEVICE_TASK_FINISHED、不写审计。
func (uc *TaskUsecase) CancelTask(ctx context.Context, kind TaskKind, tenantID, id uuid.UUID) (*Task, error) {
	scope, creator, err := taskScope(ctx)
	if err != nil {
		return nil, err
	}
	var (
		out       *Task
		committed func(context.Context)
	)
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		cur, err := uc.visibleTask(ctx, kind, tenantID, id, scope, creator)
		if err != nil {
			return err
		}
		t, changed, after, err := uc.d.Tasks.RequestCancel(ctx, kind, tenantID, id, creator)
		if err != nil {
			return err
		}
		out, committed = t, after
		if !changed {
			return nil
		}
		entry := taskAudit(t, "canceled")
		entry.Old, entry.New = cur, t
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return nil, err
	}
	if committed != nil {
		committed(ctx)
	}
	return out, nil
}

// DownloadGrant 是签发下载地址的结果。
type DownloadGrant struct {
	URL PresignedURL
}

// TaskDownloadAudit 是 download_url_generated 审计的新值（不含 URL）。
type TaskDownloadAudit struct {
	File       TaskFileName
	ExpireTime time.Time
}

// DownloadURL 签发结果文件的下载地址（第 6.10 节）：任务可见、已结束、有该文件且未过期（否则 DEVICE_TASK_FILE_UNAVAILABLE，
// rule=not_ready / absent / expired），签发预签名 GET 后在事务内写审计（不含 URL）再返回。对象实际缺失时照常签发。
func (uc *TaskUsecase) DownloadURL(ctx context.Context, kind TaskKind, tenantID, id uuid.UUID, file TaskFileName,
) (*DownloadGrant, error) {
	t, err := uc.GetTask(ctx, kind, tenantID, id)
	if err != nil {
		return nil, err
	}
	f, err := uc.availableFile(t, file)
	if err != nil {
		return nil, err
	}
	url, err := uc.d.Objects.PresignDownload(ctx, tenantID, f.Key, uc.d.Limits.URLTTL)
	if err != nil {
		return nil, err
	}
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		entry := taskAudit(t, "download_url_generated")
		entry.New = &TaskDownloadAudit{File: file, ExpireTime: url.Expires}
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return nil, err
	}
	return &DownloadGrant{URL: url}, nil
}

// fileUnavailable 返回 DEVICE_TASK_FILE_UNAVAILABLE。
func fileUnavailable(file TaskFileName, rule string) *errorx.Error {
	return ErrDeviceTaskFileUnavailable.WithMetadata("file", string(file), "rule", rule)
}

// availableFile 返回可下载的结果文件。
func (uc *TaskUsecase) availableFile(t *Task, file TaskFileName) (*TaskFile, error) {
	if !t.State.Terminal() {
		return nil, fileUnavailable(file, FileRuleNotReady)
	}
	f, err := ResultFile(t, file)
	if err != nil {
		return nil, err
	}
	if f == nil || f.Key == "" {
		return nil, fileUnavailable(file, FileRuleAbsent)
	}
	if _, expired := uc.FileExpiry(t); expired {
		return nil, fileUnavailable(file, FileRuleExpired)
	}
	return f, nil
}

// ResultFile 返回任务结果中记录的文件（导入为 failures / result，导出为 devices）；没有时为 nil。
func ResultFile(t *Task, file TaskFileName) (*TaskFile, error) {
	switch {
	case t.Kind == TaskKindImport && (file == TaskFileFailures || file == TaskFileResult):
		res, err := ImportResultOf(t)
		if err != nil {
			return nil, err
		}
		if file == TaskFileFailures {
			return res.FailureFile, nil
		}
		return res.ResultFile, nil
	case t.Kind == TaskKindExport && file == TaskFileDevices:
		res, err := ExportResultOf(t)
		if err != nil {
			return nil, err
		}
		return res.File, nil
	default:
		return nil, nil
	}
}

// FileExpiry 返回结果文件的过期时间（结束时间加生命周期）与是否已过期（按当前时间判定）；任务未结束时为零值。
func (uc *TaskUsecase) FileExpiry(t *Task) (time.Time, bool) {
	if t.EndTime == nil {
		return time.Time{}, false
	}
	expire := t.EndTime.Add(TaskFileLifetime)
	return expire, !uc.d.Clock.Now().Before(expire)
}

// TaskCleanupAudit 是平台任务 device_task.cleaned 审计的新值。
type TaskCleanupAudit struct {
	Deleted, Failed int
}

// AuditCleanup 在平台租户写一条任务清理审计（PG-28，第 8.3 节；pkg/lro 清理组件每次运行调用一次）。
func (uc *TaskUsecase) AuditCleanup(ctx context.Context, deleted, failed int) error {
	return uc.d.Tx.InTx(ctx, PlatformTenantID, func(ctx context.Context) error {
		return uc.d.Auditor.Record(ctx, AuditEntry{
			TenantID: PlatformTenantID, Entity: auditEntityTask, Action: "cleaned", ResourceType: taskResourceType,
			New: &TaskCleanupAudit{Deleted: deleted, Failed: failed}, Actor: SystemActor(ServiceName),
		})
	})
}
