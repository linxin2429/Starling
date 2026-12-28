// Package biz 管理告警策略的发布和一次事故的处置。判定来自 rule；发送结果由 notify 确认。
package biz

import (
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 领域原因与 alarm/v1/errors.proto 对齐；不可见与跨租户使用同一错误。
var (
	ErrNotFound       = errorx.NotFound("ALARM_NOT_FOUND", "告警资源不存在")
	ErrPolicyNotFound = errorx.NotFound("ALARM_POLICY_NOT_FOUND", "告警策略不存在")
	ErrTaskNotFound   = errorx.NotFound("ALARM_EXPORT_TASK_NOT_FOUND", "告警导出任务不存在")
	ErrPolicy         = errorx.InvalidArgument("ALARM_POLICY_INVALID", "策略定义不合法")
	ErrOverride       = errorx.InvalidArgument("ALARM_OVERRIDE_INVALID", "设备覆盖不合法")
	ErrSchedule       = errorx.InvalidArgument("ALARM_SCHEDULE_INVALID", "排班或静默时间不合法")
	ErrRange          = errorx.OutOfRange("ALARM_CHANGE_RANGE_INVALID", "告警变化序号超出可读范围")
	ErrSignal         = errorx.AlreadyExists("ALARM_SIGNAL_CONFLICT", "同一动作或序号的内容不一致")
	ErrState          = errorx.FailedPrecondition("ALARM_STATE_INVALID", "当前状态不允许此操作")
	ErrInUse          = errorx.FailedPrecondition("ALARM_REVISION_IN_USE", "修订正在交接或仍被引用")
	ErrRoute          = errorx.FailedPrecondition("ALARM_ROUTE_DISABLED", "路由不可用或未获审批")
	ErrHistory        = errorx.FailedPrecondition("ALARM_HISTORY_UNAVAILABLE", "历史未保留或证据不完整")
	ErrExportLimit    = errorx.FailedPrecondition("ALARM_EXPORT_LIMIT_EXCEEDED", "已超出导出限制")
	ErrFile           = errorx.FailedPrecondition("ALARM_EXPORT_FILE_UNAVAILABLE", "导出文件未就绪或无法核实")
	ErrDenied         = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "无权执行此操作")
	ErrConflict       = errorx.Aborted(errorx.ReasonConflict, "资源已被修改，请重新读取")
	ErrUnavailable    = errorx.Unavailable(errorx.ReasonUnavailable, "外部依赖不可用")
	ErrQuota          = errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "告警资源已达配额上限")
	ErrInvalid        = errorx.InvalidArgument(errorx.ReasonInvalidArgument, "请求字段不合法")
)

// ResourceKind 标识租户内的配置种类。
type ResourceKind string

// 允许创建和修改的配置。
const (
	Template ResourceKind = "template"
	Policy   ResourceKind = "policy"
	Silence  ResourceKind = "silence"
	OnCall   ResourceKind = "on_call_group"
)

// 同步状态。保存草稿不会切换活动指针。
const (
	Draft     = "DRAFT"
	Preparing = "PREPARING"
	Handover  = "HANDING_OVER"
	Active    = "ACTIVE"
	Disabled  = "DISABLED"
	Failed    = "FAILED"
)

// Kind 是受控的告警判定类别。
type Kind int32

// 受控条件，零值不可发布。
const (
	Threshold Kind = iota + 1
	Event
	Offline
	Missing
	Aggregate
	Scene
	Platform
)

// SignalKind 是有序动作的两种取值。
type SignalKind int32

// 业务信号，不以状态快照代替信号。
const (
	Raise SignalKind = 1
	Clear SignalKind = 2
)

// Resource 管理草稿、发布指针与对账诊断，Revision 只用于写冲突检测。
type Resource struct {
	TenantID, ID string
	Kind         ResourceKind
	Definition
	Revision, Desired, Active         int64
	Status, Diagnostic                string
	BindingID, VersionID              string
	CreatedAt, UpdatedAt, EffectiveAt time.Time
	Deleted                           bool
}

// Definition 是一份配置的持久快照，原始备注与联系方式不得进入配置。
type Definition struct {
	DisplayName      string
	Spec             Spec         `json:",omitzero"`
	Overridable      []string     `json:",omitempty"`
	TemplateID       string       `json:",omitempty"`
	TemplateRevision int64        `json:",omitzero"`
	Level            int32        `json:",omitzero"`
	Route            Route        `json:",omitzero"`
	NotifyClear      bool         `json:",omitzero"`
	Escalations      []Escalation `json:",omitempty"`
	Storm            *Storm       `json:",omitzero"`
	Inhibition       *Inhibition  `json:",omitzero"`
	Quiet            Quiet        `json:",omitzero"`
	Roster           Roster       `json:",omitzero"`
}

// Spec 是去掉通知、排班与处置规则后的托管定义。
type Spec struct {
	Kind                         Kind
	ProductID, GroupID           string
	ModelVersion                 int64
	DeviceIDs                    []string
	Identifier, Unit, ClearEvent string
	Low                          bool
	Parameters                   Parameters
	Overrides                    []Override
	Platform                     *Security
	Dimensions                   []Dimension
	Signals                      []SignalKind
	Aggregate                    *Window
	EventParameters              map[string]string
}

// Parameters 以非空指针区分覆盖零值与从上层继承。
type Parameters struct {
	Threshold      *float64       `json:",omitzero"`
	ClearThreshold *float64       `json:",omitzero"`
	RaiseAfter     *time.Duration `json:",omitzero"`
	ClearAfter     *time.Duration `json:",omitzero"`
	MaxGap         *time.Duration `json:",omitzero"`
	Lateness       *time.Duration `json:",omitzero"`
	FirstGrace     *time.Duration `json:",omitzero"`
	RepeatAfter    *time.Duration `json:",omitzero"`
}

// Override 表示某一设备的参数差异；未给出参数时删除覆盖。
type Override struct {
	DeviceID   string
	Parameters *Parameters `json:",omitzero"`
}

// Window 固定聚合计划。
type Window struct {
	MinSamples                            int64
	Operation, Expression, TimeZone, TZDB string
	Length                                time.Duration
}

// Security 将安全样本限定在允许的来源、类别、范围与租户对象。
type Security struct {
	Source, Kind, Scope, SubjectID string
}

// Dimension 声明一个离散的、有界的去重维度。
type Dimension struct {
	Identifier, Type, Constant string
	Values                     []string
	Minimum, Maximum           int64
}

// Route 固定通知审批修订。有效期由已审批的路由决定。
type Route struct {
	Security bool
	ID       string
	Revision int64
	TTL      time.Duration
}

// Escalation 的偏移始终从第一次触发开始计算。
type Escalation struct {
	Offset time.Duration
	Route  Route
}

// Storm 约定固定 UTC 时间窗和最小合并数。
type Storm struct {
	MaxMembers int32 `json:",omitzero"`
	Window     time.Duration
	Threshold  int32
}

func (s Storm) groupSize() int32 {
	if s.MaxMembers < 2 || s.MaxMembers > 1000 {
		return 1000
	}
	return s.MaxMembers
}

// Inhibition 只支持一个显式父设备，不从设备名猜测拓扑。
type Inhibition struct {
	ParentPolicyID, ParentDeviceID string
	ChildDeviceIDs                 []string
}

// Grant 只保留发布时的权限快照，不保存调用令牌。
type Grant struct {
	UserVersion, PermissionVersion, OrgTreeVersion int64
	ID, AuthorizerID                               string
	TenantEpoch, PrincipalEpoch, GrantEpoch        int64
	Permissions                                    []string
}

// Release 表示不可变配置、授权及当前托管进度。ID 在所有重试间保持不变。
type Release struct {
	ID, TenantID, ResourceID        string
	Kind                            ResourceKind
	Revision, Previous              int64
	Definition                      Definition
	Grant                           Grant
	Status, RequestID               string
	BindingID, VersionID, ReleaseID string
	EffectiveAt                     time.Time
	Digest                          []byte
	Disable                         bool
	PageToken                       string
	Sealed                          bool
}

// IsID 只接受标准小写 UUID，防止等价表示绕过对象比较。
func IsID(s string) bool {
	id, err := idgen.Parse(s)
	return err == nil && id.String() == s && id.Version() != 0
}
