package catalog

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// Store 通过上下文传递同一个租户事务。所有写方法只在明确的事务边界内执行。
type Store interface {
	Drafts
	Directory
	Releases
	Evidence
	InTx(ctx context.Context, tenant string, fn func(context.Context) error) error
	Reserve(ctx context.Context, c Change) ([]byte, error)
	Replay(ctx context.Context, c Change) ([]byte, error)
	Finish(ctx context.Context, c Change, resource string, raw []byte) error
	Audit(ctx context.Context, c Change, resource string) error
	Clean(ctx context.Context, tenant string, at time.Time) error
}

// Drafts 保存可编辑资料及独立加密的脚本。
type Drafts interface {
	Rules(ctx context.Context, q Query) ([]Rule, error)
	Bindings(ctx context.Context, q Query) ([]Binding, error)
	SaveRule(ctx context.Context, r Rule, remove bool, limit int64) error
	SaveBinding(ctx context.Context, b Binding, remove bool) error
	Protect(ctx context.Context, tenant, ruleID string, scripts []Script) ([]Protected, error)
	SaveScripts(ctx context.Context, r Rule, scripts []Protected) error
	Script(ctx context.Context, tenant, ruleID, nodeID, digest string) (string, error)
	References(ctx context.Context, tenant, kind, resource string, revision int64) (int64, error)
}

// Protected 是已按租户和资源关联加密的脚本。
type Protected struct {
	ID, NodeID, Digest string
	Cipher             []byte
	Version            int64
}

// Directory 管理目录、对象区间、覆盖水位和各副本的短期确认。
type Directory interface {
	Ensure(ctx context.Context, tenant string) error
	Tenants(ctx context.Context, after string, limit int) ([]string, error)
	Mark(ctx context.Context, tenant string, lock bool) (Mark, error)
	Snapshot(ctx context.Context, tenant string) (Snapshot, error)
	Cover(ctx context.Context, m Mark, replica string, digest [32]byte) (Mark, error)
	Guard(ctx context.Context, tenant string, entries []workflow.Binding) error
	Acquire(ctx context.Context, tenant, replica string, generation int64) (Mark, error)
	UpdateScope(ctx context.Context, m Mark, d Delta) error
}

// Releases 实现只追加版本和候选，发布事务只能由任务推进。
type Releases interface {
	Versions(ctx context.Context, q Query) ([]Version, error)
	History(ctx context.Context, q Query) ([]Release, error)
	Submit(ctx context.Context, r Release, related ...Release) (Task, error)
	Stage(ctx context.Context, r Release, objects []Seed) error
	Ready(ctx context.Context, r Release, digest [32]byte) (bool, error)
	Activate(ctx context.Context, r Release, related []Release) error
	Tasks(ctx context.Context, q Query, kind string) ([]Task, error)
	Cancel(ctx context.Context, c Change, taskID, kind string) (Task, error)
	PendingSeeds(ctx context.Context, tenant string, limit int) ([]Seed, error)
	CloseSeed(ctx context.Context, tenant string, s Seed) (bool, error)
}

// Evidence 封闭托管信号清单并在同一事务中保存诊断和受理记录。
type Evidence interface {
	Fences(ctx context.Context, q Query, revision int64) ([]Fence, error)
	Seal(ctx context.Context, r Release, f SealCheck) error
	Head(ctx context.Context, tenant, policy string, revision int64) (Release, error)
	CreateDiagnostic(ctx context.Context, d Diagnostic) error
	DeleteDiagnostic(ctx context.Context, d Diagnostic) error
	Diagnostics(ctx context.Context, q Query) ([]Diagnostic, error)
	Record(ctx context.Context, e workflow.ExecutionView) error
	ResumeInput(ctx context.Context, t Trigger) (workflow.RunRequest, string, error)
	Accept(ctx context.Context, t Trigger, r workflow.RunRequest) (workflow.RunRequest, string, error)
	Completed(ctx context.Context, r workflow.RunRequest, execution string) error
}

// Check 冻结复核所需的原身份、应用密钥版本及授权三代。
type Check struct {
	Grant       workflow.Grant
	AccessKey   string
	AppRevision int64
	RequireAll  bool
}

// Lease 表示一批强校验结果，广播撤销即时使其失效。
type Lease interface {
	Valid() bool
	CanDispatch() bool
}

// Access 只在事务外调用，任何错误均不能解释为目标或对象不存在。
type Access interface {
	TenantLimit(ctx context.Context, tenant, key string) (int64, error)
	CheckOrigins(ctx context.Context, tenant string, checks []Check) ([]bool, Lease, error)
	Check(ctx context.Context, tenant string, checks []Check) ([]workflow.Grant, Lease, error)
	Changes(ctx context.Context, m Mark) (Changes, error)
	Verify(ctx context.Context, tenant string, devices, groups []string) (Proof, error)
	Visible(ctx context.Context, a Actor, ids []string) ([]string, error)
	Model(ctx context.Context, tenant, product string, version int64) (Model, error)
	Target(ctx context.Context, tenant string, a ruleengine.Action) (ruleengine.Target, error)
	Signal(ctx context.Context, tenant string, a ruleengine.Action) (SignalTarget, error)
	Command(ctx context.Context, tenant string, m Model, a ruleengine.Action) (Risk, error)
	ValidateScript(ctx context.Context, tenant, ruleID string, s Script) error
	TestScript(ctx context.Context, tenant, ruleID string, s Script, in []byte) ([]byte, string, error)
}

// Runtime 负责执行、等待和动作。Schedule 在发布或范围成员登记事务中调用。
type Runtime interface {
	workflow.Views
	ManagedActions(ctx context.Context, tenant string, actionIDs []string) (map[string]workflow.Dispatch, error)
	CheckExpansion(ctx context.Context, tenant string) error
	AlarmStarted(ctx context.Context, tenant string) (bool, error)
	Schedule(ctx context.Context, b workflow.Binding, at time.Time, enabled bool) error
}

// Metrics 记录预检、覆盖、不完整范围和授权复核。
type Metrics interface {
	QuotaRejected(ctx context.Context, key string)
	Engine(ctx context.Context, stage string, duration time.Duration)
	Candidates(ctx context.Context, source string, n int)
	ScopeLag(age time.Duration)
	ScopeGap(ctx context.Context, reason string)
	Blocked(ctx context.Context, reason observe.Reason)
}

// Seed 代表首报等待或定时的幂等登记意图。
type Seed struct {
	Cancel                                        bool
	ID, ReleaseID, BindingID, ObjectID, SegmentID string
	At                                            time.Time
}

// Mark 是目录的串行化代次和连续投影水位。
type Mark struct {
	ScopeCoveredBefore                                time.Time
	TenantID, Owner                                   string
	Generation, ScopeSeq, Fence                       int64
	Ready                                             bool
	CheckedAt, CoveredBefore, LastCutover, LeaseUntil time.Time
}

// Snapshot 在一个一致读事务中取得启用区间、候选、设备投影及诊断标记。
type Snapshot struct {
	Mark
	Releases    []Release
	Segments    []Segment
	Diagnostics []Diagnostic
}

// Key 中 DEVICE 或 GROUP 的 Parent 和 ID 相同，成员关系的 Parent 为组 ID。
type Key struct{ Kind, Parent, ID string }

// Segment 描述一个不可复用的设备或成员连续段。
type Segment struct {
	Key
	ID          string
	Seq         int64
	From, Until time.Time
	Data        Metadata
}

// Metadata 只包含设备范围协议的稳定字段。
type Metadata struct {
	ProductID, ProductKey, DeviceName, DisplayName, DepartmentID string
	Tags                                                         map[string]string
	Disabled, Dynamic                                            bool
	Since                                                        time.Time
	Filter                                                       string
	Revision                                                     int64
}

// Mutation 是完整设备事务内的一次有序改动。
type Mutation struct {
	Key
	Seq    int64
	Delete bool
	Data   Metadata
}

// Changes 能同时表示初次快照、重建和逐事务追赶。
type Changes struct {
	// Gap 仅当增量不可重建且本次为替换既有投影的全量快照时为真。
	Gap     bool
	Full    bool
	Through int64
	Rows    []Mutation
}

// Delta 包含同一切换点新增和封闭的对象段。
type Delta struct {
	// Gap 要求在投影事务锁定的最后可信上界与实际切换点之间写入缺口。
	Gap     bool
	Through int64
	At      time.Time
	Adds    []Segment
	Ends    []Segment
	Seeds   []Seed
}

// Proof 是指定有限对象在权威设备服务相同水位下的当前证据。
type Proof struct {
	Seq        int64
	Active     map[string]Metadata
	Groups     map[string]Metadata
	Membership map[string]map[string]bool
}
