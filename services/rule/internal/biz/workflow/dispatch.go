// Package workflow 在规则内核与持久化端口之间协调决定、等待、交付及恢复。
package workflow

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// Grant 是首次授权时冻结的权限上界，续租不更新原始三代。
type Grant struct {
	ID             string
	AuthorizerID   string
	PrincipalType  string
	TenantEpoch    int64
	PrincipalEpoch int64
	GrantEpoch     int64
	OrgTreeVersion int64
	Permissions    []string
	DataScope      int32
	DepartmentIDs  []string
	Creator        string
}

// Member 固化源设备、依赖和目标当时的连续成员段。
type Member struct {
	Role                        string
	ProductID                   string
	ModelVersion, ScriptVersion int64
	BindingID                   string
	BindingRevision             int64
	SelectorID                  string
	DeviceID                    string
	MembershipSegmentID         string
}

// Dispatch 是已固定的单次派发，各分支不共享可写载荷。
type Dispatch struct {
	// Ancestors 按根到直接父的顺序保存完整授权来源，不包含上游载荷。
	Ancestors                     []Dispatch
	SelectedAt                    time.Time
	SecurityScope, SecuritySource string
	ReadOnly                      bool
	TenantID                      string
	DispatchID                    string
	ActionID                      string
	RequestID                     string
	ExecutionID                   string
	RuleID                        string
	BindingID                     string
	BindingRevision               int64
	VersionID                     string
	NodeID                        string
	DestinationID                 string
	TargetRevision                int64
	RouteRevision                 int64
	SchemaRevision                int64
	Grant                         Grant
	Members                       []Member
	ScopeRevision                 int64
	MembershipSegmentID           string
	ProductID                     string
	DeviceID                      string
	ObjectType                    string
	ObjectID                      string
	InputMID                      string
	RootMID                       string
	CausationMID                  string
	Hop                           int32
	EventTime                     time.Time
	Deadline                      time.Time
	SourceKind                    string
	Kind                          string
	ActorID                       string
	AccessKeyRef                  string
	AppRevision                   int64
	Initiator                     Grant
	TopicClass                    string
	ContentType                   string
	Payload                       []byte
}

// Result 是独立下游工作项的一次完整观察。零值代表尚无证据。
type Result struct {
	Revision       int64
	DownstreamID   string
	Status         string
	Reason         string
	AcceptedAt     time.Time
	CompletedAt    time.Time
	ReconcileUntil time.Time
	Retryable      bool
	Outputs        map[string]ruleengine.Value
}

// Destination 负责指定类型的持久交接。Freeze 在同一租户事务中提交，禁止在其中外发。
// Result 查询已接管事实。Retry 仅重试明确允许再次交付的工作项。
type Destination interface {
	Freeze(ctx context.Context, a Dispatch) error
	Result(ctx context.Context, tenantID, actionID string) (Result, error)
	Retry(ctx context.Context, tenantID, actionID, requestID string) error
}

// CommandWindowOpen 在真实交付前核对 command 所需最短窗口。
// 异步任务须保留至少十秒有效期，同步任务须覆盖五秒设备等待和一秒接管。
func (a *Action) CommandWindowOpen(at time.Time) bool {
	if !IsCommand(a.Intent.Kind) {
		return true
	}
	minLife := 10 * time.Second
	if a.Intent.Kind == ruleengine.InvokeService && a.Synchronous != nil && *a.Synchronous {
		minLife = 6 * time.Second
	}
	return !a.Dispatch.Deadline.Before(at.Add(minLife))
}
