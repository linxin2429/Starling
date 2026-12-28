package workflow

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// Catalog 按可信接收时刻选版，状态或动作提交前由 Lock 在业务事务内核对快照。
// 未覆盖的区间必须报错，不能用空列表表示。Authorize、Toggle 只能在事务外调用。
type Catalog interface {
	Select(ctx context.Context, q Selection) ([]Binding, error)
	Lock(ctx context.Context, tenantID string, selected []Binding) error
	Authorize(ctx context.Context, q Dispatch) (time.Time, error)
	Toggle(ctx context.Context, q Dispatch, enable bool) (Result, error)
	Diagnose(ctx context.Context, execution ExecutionView) error
	CompleteInput(ctx context.Context, r RunRequest, execution string) error
}

// Selection 给出一次快照查找的范围。固定版本和绑定修订用于已选中分支的恢复。
type Selection struct {
	// Observe 仅供首次处理普通观测时查找当前可结算的托管出口。
	// 已有动作、恢复查询和等待结算不得改写自己的固定版本。
	Observe bool
	// Restore 限定既有执行的固定版本只读恢复，产生后继前仍需重新核权。
	Restore                                   bool
	ModelVersion                              int64
	SecuritySource, SecurityScope             string
	TenantID, RuleID, BindingID, VersionID    string
	ProductID, DeviceID, ObjectType, ObjectID string
	At                                        time.Time
	Kind                                      ruleengine.Source
	Keys                                      []string
	Revision                                  int64
}

// Binding 是一次只读的目录命中，不能将未验证的设备输入当作授权依据。
type Binding struct {
	// Settlement 是兼容旧观测的活动出口。Retired 表示已断段，只持久化选版终态。
	Settlement                                        *Binding `json:"-"`
	Retired                                           bool     `json:"-"`
	TenantID, RuleID, ReleaseID, BindingID, VersionID string
	BindingRevision, CatalogGeneration, ScopeRevision int64
	ProductID, DeviceID, MembershipSegmentID          string
	ModelVersion, ScriptVersion                       int64
	StateEpoch                                        string
	ValidFrom                                         time.Time
	PolicyID                                          string
	PolicyRevision                                    int64
	Grant                                             Grant
	Members                                           []Member
	Plan                                              *ruleengine.Plan
	Definition                                        ruleengine.Definition
	Parameters                                        ruleengine.Parameters
	Dimensions                                        []Dimension
	SignalDimensions                                  map[string][]Dimension
	Synchronous                                       map[string]bool
	Diagnostic                                        bool
}

// Dimension 为发布时确定的信号去重分量。常量为空时，从经过类型校验的输入参数取值。
type Dimension struct {
	Identifier string
	Constant   string
}
