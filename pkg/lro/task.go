package lro

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
)

// State 是任务状态，取值与任务表 state 列一致。
type State string

// 任务状态（ADR-0036）。
const (
	StateQueued    State = "queued"
	StateRunning   State = "running"
	StateSucceeded State = "succeeded"
	StateFailed    State = "failed"
	StateCanceled  State = "canceled"
)

// Terminal 判断是否为终态（succeeded、failed、canceled）。
func (s State) Terminal() bool {
	return s == StateSucceeded || s == StateFailed || s == StateCanceled
}

// 任务字段的大小上限（ADR-0036 约定 1）：按写入的 JSON 字节数判定。
const (
	MaxParamsBytes     = 8 << 10
	MaxCheckpointBytes = 256 << 10
	MaxResultBytes     = 64 << 10
)

// Store 返回的错误（服务按需映射为自己的错误原因）。
var (
	// ErrNotFound 表示任务不存在（或不属于该租户）。
	ErrNotFound = errors.New("lro: 任务不存在")
	// ErrFinished 表示任务已成功或已失败、或在收尾中且目标为成功或失败，不能再取消。
	ErrFinished = errors.New("lro: 任务已结束")
	// ErrInvalidTask 表示任务字段或步骤结果非法（编程错误或超过大小上限）。
	ErrInvalidTask = errors.New("lro: 任务字段非法")
)

// kindPattern 是任务种类：小写字母开头，只含小写字母、数字与下划线（同时是 subject token 与 ce-type 的一段）。
var kindPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

// Task 是一个长任务。由 Store 读取或写入；服务只设置创建所需的字段（见 Store.Create）。
type Task struct {
	TenantID, ID uuid.UUID
	// Kind 为任务种类（如 import、export）。
	Kind  string
	State State
	// PendingState 为收尾中的目标终态；只在 running 且已排入收尾步骤时非空。
	PendingState    State
	ProgressPercent int
	// Step 为下一步的序号（从 0 起）。
	Step int64
	// Attempt 为最近一次处理本任务步骤消息时的投递次数。
	Attempt         int
	CancelRequested bool
	// Params 为任务参数与创建者快照（JSON 对象，≤ MaxParamsBytes），创建后不变。
	Params json.RawMessage
	// Checkpoint 为步骤之间的进度（≤ MaxCheckpointBytes）。
	Checkpoint json.RawMessage
	// Result 为累计的结果（≤ MaxResultBytes），任何终态都有。
	Result json.RawMessage
	// Error 为失败、取消或收尾目标的原因；没有时为 nil。
	Error *statuspb.Status
	// CreatedBy 为创建者（可见性与审计操作者）。
	CreatedBy          string
	CreatedAt          time.Time
	StartTime, EndTime *time.Time
	// ProgressTime 为最近一次推进的时间（创建时取创建时间）。
	ProgressTime time.Time

	// ended 非空表示本任务在当前事务内由 Store 置为终态，提交后由 Store.Committed 触发 AfterTerminal。
	ended *ending
}

// ending 记录一次进入终态的路径（指标标签）。
type ending struct{ path string }

// 进入终态的路径（iot_lro_tasks_finished_total 的 path 标签）。
const (
	// PathStep：步骤结果（Succeed、Fail、Finish、收尾完成、运行中看到取消标记）。
	PathStep = "step"
	// PathCancel：排队中的任务被 RequestCancel 直接取消。
	PathCancel = "cancel"
	// PathError：步骤返回永久错误（mq.Permanent）。
	PathError = "error"
	// PathMaxDeliver：步骤在最后一次投递仍失败（含超过 HandlerTimeout）。
	PathMaxDeliver = "max_deliver"
	// PathCleanup：超过 stuck_after 未推进，由 Cleaner 置为失败。
	PathCleanup = "cleanup"
)

// validKind 校验任务种类。
func validKind(kind string) error {
	if !kindPattern.MatchString(kind) {
		return fmt.Errorf("%w: 任务种类 %q 不合规（小写字母开头，只含 [a-z0-9_]，≤ 32 字节）", ErrInvalidTask, kind)
	}
	return nil
}

// checkJSON 校验 JSON 字段：合法且不超过 limit 字节；object 为 true 时必须是 JSON 对象。
func checkJSON(field string, v json.RawMessage, limit int, object bool) error {
	if len(v) > limit {
		return fmt.Errorf("%w: %s 为 %d 字节，超过上限 %d", ErrInvalidTask, field, len(v), limit)
	}
	if !json.Valid(v) {
		return fmt.Errorf("%w: %s 不是合法的 JSON", ErrInvalidTask, field)
	}
	if object && !bytes.HasPrefix(bytes.TrimLeft(v, " \t\r\n"), []byte("{")) {
		return fmt.Errorf("%w: %s 必须是 JSON 对象", ErrInvalidTask, field)
	}
	return nil
}

// orEmpty 返回 v；v 为空时返回空 JSON 对象。
func orEmpty(v json.RawMessage) json.RawMessage {
	if len(v) == 0 {
		return json.RawMessage(`{}`)
	}
	return v
}
