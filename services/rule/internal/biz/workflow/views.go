package workflow

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// RunRequest 来自手动或签名入口。MID 是首次受理时分配的内部 ID。
type RunRequest struct {
	TenantID, RuleID, BindingID, MID, RequestID string
	VersionID                                   string
	BindingRevision                             int64
	DeviceID, ProductID, SourceEventID          string
	ActorID, AccessKeyRef                       string
	AppRevision                                 int64
	AcceptedAt                                  time.Time
	InputJSON                                   []byte
	Grant                                       Grant
}

// Query 用于当前主体已独立授权的执行查询。非 All 时只能列出可证明的单对象执行。
type Query struct {
	TenantID, RuleID, BindingID, VersionID   string
	ExecutionID, ActionID, InputMID, RootMID string
	ObjectID, Status, AfterID                string
	Start, End                               time.Time
	Limit                                    int
	All                                      bool
	DeviceIDs                                []string
}

// ExecutionView 为不含输入和授权原文的执行摘要。
type ExecutionView struct {
	ID, TenantID, RuleID, BindingID, VersionID, ReleaseID string
	InputMID, RootMID, CausationMID, SourceKind           string
	ObjectType, ObjectID, Status, Reason, ArchiveStatus   string
	Hop                                                   int32
	Revision, BindingRevision                             int64
	CreatedAt, UpdatedAt, Deadline, CompletedAt           time.Time
	ActionCount, FailedCount                              int
	Restricted                                            bool
	Trace                                                 []ruleengine.Trace
}

// ActionView 为可查询的单分支结果，不返回收件地址、脚本输出或密钥。
type ActionView struct {
	ID, ExecutionID, NodeID, Kind, StepPath                                  string
	Status, Reason, DownstreamID                                             string
	Revision, DownstreamRevision                                             int64
	CreatedAt, UpdatedAt, Deadline, AcceptedAt, CompletedAt, GateSatisfiedAt time.Time
	Attempts                                                                 int
	Retryable                                                                bool
}

// WaitView 表示指定代次的唤醒证据。
type WaitView struct {
	ID, BindingID, ObjectType, ObjectID, StateEpoch, NodeID string
	ActionID, Kind, Status, FireID                          string
	Generation                                              int64
	FireAt, CreatedAt, UpdatedAt                            time.Time
}

// RetryRequest 指明原动作、期望修订和人工操作审计信息，不能修改目标。
type RetryRequest struct {
	TenantID, ExecutionID, ActionID, RequestID string
	ActorID, Reason                            string
	ExpectedRevision                           int64
}

// RetryApproval 只从已核准的原动作提取审计所需字段，不接受请求覆盖或参与请求摘要。
type RetryApproval struct {
	DestinationID, GrantID     string
	TargetRevision, GrantEpoch int64
	Until                      time.Time
}

// RecomputeRequest 唯一确定一次已发布聚合的更正请求，不接受任意时间窗或过滤条件。
type RecomputeRequest struct {
	TenantID, RuleID, BindingID, OccurrenceID, RequestID string
	ActorID, Reason                                      string
	ExpectedRevision                                     int64
	Grant                                                Grant
}

// Difference 为已核实的统计变化。不可触发实际动作。
type Difference struct {
	DeviceID                        string
	Previous, Current               ruleengine.Value
	PreviousCount, CurrentCount     int64
	PreviousQuality, CurrentQuality string
	Revision                        int64
}

// SignalKey 按托管策略中的原维度次序查证已经提交的信号。
type SignalKey struct {
	TenantID, PolicyID, ObjectType, ObjectID string
	PolicyRevision, Sequence                 int64
	DedupValues                              []string
}

// SignalRecord 返回原请求 ID 和已保存的 alarm.v1.AlarmSignal 字节，不重新拼装动作。
type SignalRecord struct {
	RequestID, ActionID string
	Signal              []byte
	Skipped             bool
	Reason              string
}

// CommandPermit 必须与原命令的授权逐字段一致，许可仅可短时使用。
type CommandPermit struct {
	ValidUntil                                        time.Time
	Grant                                             Grant
	ProductID                                         string
	ModelVersion, ScriptVersion, TargetPolicyRevision int64
	MembershipDigest, TargetPolicyDigest              []byte
}

// Views 提供北向管理与内部查证端口。列表按 ID 升序，AfterID 为排他下界。
type Views interface {
	Run(ctx context.Context, r RunRequest) (ExecutionView, error)
	GetExecution(ctx context.Context, q Query) (ExecutionView, error)
	ListExecutions(ctx context.Context, q Query) ([]ExecutionView, error)
	GetAction(ctx context.Context, q Query) (ActionView, error)
	ListActions(ctx context.Context, q Query) ([]ActionView, error)
	ListWaits(ctx context.Context, q Query) ([]WaitView, error)
	RetryAction(ctx context.Context, r RetryRequest) (ActionView, error)
	Recompute(ctx context.Context, r RecomputeRequest) (string, error)
	ListDifferences(ctx context.Context, tenantID, taskID, actorID, afterID string, limit int) ([]Difference, error)
	AuthorizeCommandDispatch(ctx context.Context, tenantID, actionID, deviceID, versionID string,
		requestHash []byte) (CommandPermit, error)
	CheckNotificationAuthorization(ctx context.Context, tenantID, notificationID, actionID, routeID string,
		routeRevision int64, requestDigest []byte) (time.Time, string, error)
	CheckManagedAction(ctx context.Context, tenantID, policyID string, revision int64,
		deviceID, actionID string) (bool, error)
	GetAlarmSignal(ctx context.Context, k SignalKey) (SignalRecord, error)
}
