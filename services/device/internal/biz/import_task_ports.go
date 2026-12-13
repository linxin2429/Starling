package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义导入导出任务（T5，设计第 6.8～6.10 节）的领域类型与端口：任务（pkg/lro 的任务行在 biz 中的表示）、任务存储、
// 活动任务与每日签发的配额计数、导入暂存行、保存点、对象存储与步骤结果。导入导出共用的部分放在这里，导出专用的端口见
// export_task_ports.go。biz 不引用 pkg/lro 与 pkg/oss：data 以它们实现这些端口，service 把 lro 的步骤适配到 biz。

//go:generate mockgen -source=import_task_ports.go -destination=mock/mock_import_task.go -package=mock

// TaskKind 是任务种类（device_task.kind，TASKS 流 subject task.device.<kind> 的末段）。
type TaskKind string

// 任务种类。
const (
	TaskKindImport TaskKind = "import"
	TaskKindExport TaskKind = "export"
)

// TaskState 是任务状态（device_task.state 的取值）。
type TaskState string

// 任务状态（第 7.2 节）。
const (
	TaskQueued    TaskState = "queued"
	TaskRunning   TaskState = "running"
	TaskSucceeded TaskState = "succeeded"
	TaskFailed    TaskState = "failed"
	TaskCanceled  TaskState = "canceled"
)

// TaskStates 是全部任务状态（列表过滤的取值映射）。
var TaskStates = []TaskState{TaskQueued, TaskRunning, TaskSucceeded, TaskFailed, TaskCanceled}

// Terminal 判断是否为终态。
func (s TaskState) Terminal() bool {
	return s == TaskSucceeded || s == TaskFailed || s == TaskCanceled
}

// APIName 返回对外的状态枚举名（如 STATE_RUNNING），DEVICE_TASK_FINISHED 的 metadata state 与列表过滤使用它。
func (s TaskState) APIName() string {
	switch s {
	case TaskQueued:
		return "STATE_QUEUED"
	case TaskRunning:
		return "STATE_RUNNING"
	case TaskSucceeded:
		return "STATE_SUCCEEDED"
	case TaskFailed:
		return "STATE_FAILED"
	case TaskCanceled:
		return "STATE_CANCELED"
	default:
		return "STATE_UNSPECIFIED"
	}
}

// Task 是一个导入或导出任务（device_task 的一行）。Params、Checkpoint、Result 为 JSON 对象，格式见 ImportParams、
// ImportResult、ExportParams、ExportCheckpoint、ExportResult。
type Task struct {
	ID       uuid.UUID
	TenantID uuid.UUID
	Kind     TaskKind
	State    TaskState
	// PendingState 为收尾中的目标终态；只在 running 且已排入收尾步骤时非空。
	PendingState    TaskState
	ProgressPercent int
	// Step 为下一步的序号（从 0 起）。
	Step            int64
	CancelRequested bool
	Params          []byte
	Checkpoint      []byte
	Result          []byte
	// ErrorStatus 为失败或取消原因的 google.rpc.Status（protojson，biz 不解析，由 service 转换为 API 的 error）；没有时为空。
	ErrorStatus []byte
	// CreatedBy 为创建者（user:<ID> / app:<ID>），决定可见性，也是导入设备的 created_by。
	CreatedBy string
	CreatedAt time.Time
	StartTime *time.Time
	EndTime   *time.Time
}

// TaskListQuery 是任务列表的条件：Filter 为 AIP-160 子集（state、create_time、creator），Creator 非空时只列出该创建者的
// 任务（数据范围不是全部的调用方，第 6.10 节），Page 为分页。
type TaskListQuery struct {
	Filter  []listing.FilterCondition
	Creator string
	Page    listing.Page
}

// TaskStore 是任务表的读写（data 以 pkg/lro.Store 实现）。全部方法在 Transactor 的业务池事务内调用；不存在、种类不符或
// 属于他租户的任务返回 DEVICE_IMPORT_TASK_NOT_FOUND / DEVICE_EXPORT_TASK_NOT_FOUND（metadata 为资源名）。
type TaskStore interface {
	// Create 创建任务并同事务写入首步消息；t 的 ID、租户、种类、Params 与 CreatedBy 由调用方给出，其余字段由存储填写。
	Create(ctx context.Context, t *Task) error
	// Get 读取任务（不加锁）。
	Get(ctx context.Context, kind TaskKind, tenantID, id uuid.UUID) (*Task, error)
	// RequestCancel 锁住任务行后请求取消（by 为请求者）：排队中直接取消（同事务调用终态钩子），运行中设置取消标记；
	// 已请求取消、已取消或收尾目标为取消时返回当前任务与 changed=false；已成功、已失败或收尾目标为二者之一时返回
	// DEVICE_TASK_FINISHED（metadata state）。committed 必须在事务提交后调用一次（触发事务外的终态钩子）。
	RequestCancel(ctx context.Context, kind TaskKind, tenantID, id uuid.UUID, by string,
	) (t *Task, changed bool, committed func(context.Context), err error)
	// List 按创建时间倒序列出任务。
	List(ctx context.Context, kind TaskKind, tenantID uuid.UUID, q TaskListQuery) ([]*Task, error)
	// Count 统计满足条件的任务数（忽略 Page）。
	Count(ctx context.Context, kind TaskKind, tenantID uuid.UUID, q TaskListQuery) (int64, error)
}

// TaskUsageRepo 是任务相关的租户用量计数（PG-46，device_tenant_usage；data.UsageRepo 实现）。在业务写入之后调用（第 6.1 节
// 加锁顺序：用量行最后）。超出时返回 QUOTA_EXCEEDED（metadata quota）并计数。活动任务的扣减在终态钩子中，不经 biz。
type TaskUsageRepo interface {
	// AddActiveTask 活动任务数 + 1（不超过 limit）。
	AddActiveTask(ctx context.Context, tenantID uuid.UUID, limit int) error
	// AddImportUpload 当日（UTC 日 day）签发的导入上传地址数 + 1（跨日重置为 1，不超过 limit）。
	AddImportUpload(ctx context.Context, tenantID uuid.UUID, day time.Time, limit int) error
	// AddExportTask 当日创建的导出任务数 + 1（跨日重置为 1，不超过 limit）。
	AddExportTask(ctx context.Context, tenantID uuid.UUID, day time.Time, limit int) error
}

// ImportRowStatus 是导入暂存行的状态（device_import_row.status）。
type ImportRowStatus string

// 暂存行状态（第 6.8 节）。
const (
	ImportRowPending ImportRowStatus = "pending"
	ImportRowInvalid ImportRowStatus = "invalid"
	ImportRowCreated ImportRowStatus = "created"
	ImportRowFailed  ImportRowStatus = "failed"
)

// ImportRow 是导入文件的一个数据行（暂存行）。
type ImportRow struct {
	// ID 为暂存行 ID（写入时由仓储生成）。
	ID uuid.UUID
	// RowNumber 为数据行号（从 1 起，不含表头）。
	RowNumber int
	// DeviceName 为 deviceName（去掉公式转义前缀后的单元格值；不合法的行同样保留，用于失败明细）。
	DeviceName string
	// Settings 为已校验的昵称、标签与位置（部门是任务参数，不在行中）。
	Settings DeviceSettings
	Status   ImportRowStatus
	// Reason 为 invalid 与 failed 的原因（INVALID_ARGUMENT、DEVICE_NAME_DUPLICATED、DEVICE_PRODUCT_NOT_FOUND、
	// QUOTA_EXCEEDED、NOT_PROCESSED）。
	Reason string
	// Detail 只由固定的字段路径与 rule 组成，不回显输入值。
	Detail string
	// DeviceID 为本行对应的设备（created 时非空）。
	DeviceID uuid.UUID
}

// ImportRowRepo 是导入暂存行（device_import_row，业务池）。全部方法在 Transactor 的事务内调用。
type ImportRowRepo interface {
	// InsertRows 批量写入首步解析出的行（pending 与 invalid）。
	InsertRows(ctx context.Context, tenantID, taskID uuid.UUID, rows []ImportRow) error
	// PendingRows 按行号读取至多 limit 个 pending 行。
	PendingRows(ctx context.Context, tenantID, taskID uuid.UUID, limit int) ([]ImportRow, error)
	// MarkCreated 把行置为 created 并回填设备 ID（rowID → deviceID）。
	MarkCreated(ctx context.Context, tenantID uuid.UUID, created map[uuid.UUID]uuid.UUID) error
	// MarkFailed 把行置为 failed（reason、detail）。
	MarkFailed(ctx context.Context, tenantID uuid.UUID, rowIDs []uuid.UUID, reason, detail string) error
	// FailPending 把任务剩余的 pending 行置为 failed，返回行数。
	FailPending(ctx context.Context, tenantID, taskID uuid.UUID, reason, detail string) (int, error)
	// Rows 按行号读取任务的全部行（收尾步骤写明细文件；只含行号、设备名、状态、原因、说明与设备 ID）。
	Rows(ctx context.Context, tenantID, taskID uuid.UUID) ([]ImportRow, error)
}

// Savepointer 在当前事务内设置保存点执行 fn：fn 返回错误时回滚到保存点（之前的写入保留，事务仍可继续），否则释放保存点；
// 返回 fn 的错误。导入步骤以它在配额不足时撤销本批设备（第 6.8 节）。
type Savepointer interface {
	InSavepoint(ctx context.Context, fn func(ctx context.Context) error) error
}

// 对象存储的错误（TaskObjects 的错误原因链中含这两个哨兵之一时表示对应情形）。
var (
	// ErrObjectNotFound 表示对象或分片上传不存在。
	ErrObjectNotFound = errors.New("device: 对象不存在")
	// ErrObjectTooLarge 表示对象超过读取上限。
	ErrObjectTooLarge = errors.New("device: 对象超过读取上限")
)

// UploadInfo 是导入上传对象的元数据（HEAD）。
type UploadInfo struct {
	// Size 为对象字节数。
	Size int64
	// Creator 为签入预签名 URL 的签发者（对象元数据 x-amz-meta-creator）。
	Creator string
}

// PresignedURL 是预签名地址（URL 等同短期凭据，不写日志、不落库）。
type PresignedURL struct {
	URL string
	// Headers 为客户端请求时必须原样携带的头（上传）。
	Headers map[string]string
	// Expires 为过期时间。
	Expires time.Time
}

// ExportPart 是导出文件已上传的一个分片（记入检查点，跨步骤续传）。
type ExportPart struct {
	Number int32  `json:"number"`
	ETag   string `json:"etag"`
	Size   int64  `json:"size"`
}

// TaskFileName 是任务结果文件的名称（DEVICE_TASK_FILE_UNAVAILABLE 的 metadata file、审计 file 与对象名的主干）。
type TaskFileName string

// 结果文件（第 8.5 节）。
const (
	TaskFileFailures TaskFileName = "failures"
	TaskFileResult   TaskFileName = "result"
	TaskFileDevices  TaskFileName = "devices"
)

// TaskObjects 是 iot-exports 中任务对象的读写（data 以 pkg/oss 实现）。对象键只由服务端按租户与 ID 拼接（第 8.5 节）：
// 上传 {tenantId}/device/uploads/{uploadId}.csv、导入结果 {tenantId}/device/imports/{taskId}/{file}.csv、导出
// {tenantId}/device/exports/{taskId}/devices.csv。存储不可用与超时返回 UNAVAILABLE。
type TaskObjects interface {
	// PresignUpload 签发上传地址：长度、text/csv 与签发者 creator 签入 URL。
	PresignUpload(ctx context.Context, tenantID, uploadID uuid.UUID, size int64, creator string, ttl time.Duration,
	) (PresignedURL, error)
	// StatUpload 读取上传对象的元数据；不存在时返回 ErrObjectNotFound。
	StatUpload(ctx context.Context, tenantID, uploadID uuid.UUID) (UploadInfo, error)
	// ReadUpload 读取上传对象；不存在返回 ErrObjectNotFound，超过 maxBytes 返回 ErrObjectTooLarge。
	ReadUpload(ctx context.Context, tenantID, uploadID uuid.UUID, maxBytes int64) ([]byte, error)
	// DeleteUpload 删除上传对象（不存在时成功）。
	DeleteUpload(ctx context.Context, tenantID, uploadID uuid.UUID) error
	// PutImportFile 写入导入的结果文件（覆盖），返回对象键。
	PutImportFile(ctx context.Context, tenantID, taskID uuid.UUID, file TaskFileName, data []byte) (string, error)
	// StartExport 开始导出文件的分片上传，返回 upload_id。
	StartExport(ctx context.Context, tenantID, taskID uuid.UUID) (string, error)
	// UploadExportPart 以分片号 number 上传（同号覆盖，重做结果相同）。
	UploadExportPart(ctx context.Context, tenantID, taskID uuid.UUID, uploadID string, number int32, data []byte,
	) (ExportPart, error)
	// CompleteExport 完成分片上传，返回对象键；分片上传不存在时返回 ErrObjectNotFound。
	CompleteExport(ctx context.Context, tenantID, taskID uuid.UUID, uploadID string, parts []ExportPart) (string, error)
	// StatExport 返回导出文件的对象键与大小；不存在时返回 ErrObjectNotFound。
	StatExport(ctx context.Context, tenantID, taskID uuid.UUID) (string, int64, error)
	// PresignDownload 签发结果文件（任务结果中记录的对象键）的下载地址；键不属于该租户时返回错误。
	PresignDownload(ctx context.Context, tenantID uuid.UUID, key string, ttl time.Duration) (PresignedURL, error)
}

// StepOutcome 是任务步骤给出结果的方式（pkg/lro.StepContext 的端口，service 适配）：每步至多调用一次。
type StepOutcome interface {
	// Advance 推进到下一步：写入检查点（nil 不变）、累计结果（nil 不变）与进度，同事务写入下一步消息。
	Advance(checkpoint, result []byte, progressPercent int) error
	// Succeed 普通步骤直接成功；收尾步骤写入最终结果后进入目标终态。
	Succeed(result []byte) error
	// Fail 直接失败（不经收尾），err 为任务的 error。
	Fail(err error) error
	// Finish 记下目标终态 to（与 err）并排入收尾步骤（导出没有收尾步骤，直接进入终态）；result 非空时一并更新
	// 累计结果与进度，避免收尾失败或超时被清理后丢失已提交批次的计数。
	Finish(to TaskState, result []byte, progressPercent int, err error) error
}
