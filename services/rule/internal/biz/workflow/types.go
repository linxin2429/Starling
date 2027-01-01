package workflow

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// 动作状态。受理和成功分别表示接管与实际完成，未知严格禁止作为确定失败处理。
const (
	Ready     = "READY"
	Waiting   = "WAITING"
	Accepted  = "ACCEPTED"
	Succeeded = "SUCCEEDED"
	Partial   = "PARTIAL"
	Skipped   = "SKIPPED"
	Canceled  = "CANCELED"
	Expired   = "EXPIRED"
	Failed    = "FAILED"
	Unknown   = "UNKNOWN"
)

// CommandFact 保留可信终态证据，不用补记消息替代原始终态。
type CommandFact struct {
	ID, ActionID, Creator, Kind, ErrorReason   string
	CreatedAt, FinishedAt, SentAt, DeliveredAt time.Time
	Answered                                   bool
	Attempts                                   int32
}

// Input 只接受已核实的来源与 ID。Digest 覆盖原始载荷，禁止同一 ID 替换内容。
type Input struct {
	// ExtraSamples 仅用于多采样补传。每条路径的首个值在 Envelope.Fields，提交前按时刻拆开。
	ExtraSamples                  []Sample
	historyGroup                  bool
	Position                      SourcePosition
	Redelivered                   bool
	Raw                           []byte
	Envelope                      ruleengine.Envelope
	Consumer, RuleID, VersionID   string
	Revision                      int64
	ObjectType                    string
	Digest                        [32]byte
	Command                       *CommandFact
	Trigger                       *RunRequest
	SecurityScope, SecuritySource string
	AlarmID, AlarmActionID        string
	Suppressed                    bool
	AlarmSeq                      int64
	Wake                          *Wake
	Activate                      bool
	Parent                        *Dispatch
	Occurrence                    *Occurrence
}

// Checkpoint 包含单个状态键的已提交快照，以及与快照共存的唤醒定位。
type Checkpoint struct {
	PreviousID       string
	PreviousRevision int64
	ID, WaitID       string
	Snapshot         ruleengine.Snapshot
	Found            bool
	// GapEnd 是这台设备的缺口界限，与状态在同一条查询中读取。没有丢失过上报时为零值。
	GapEnd time.Time
}

// Decision 的全部状态与输出在同一输入事务中提交，未命中时 Execution 为空。
type Decision struct {
	// Selected 仅跨托管修订结算时保留输入原始选版。Binding 始终描述提交时的活动出口。
	Selected  *Binding
	Binding   Binding
	Before    Checkpoint
	After     ruleengine.Decision
	Execution *Execution
	Frame     ruleengine.Frame
}

// Execution 包含可恢复游标和本次要插入的动作，跨分支共用原始业务截止。
type Execution struct {
	Raw     []byte
	View    ExecutionView
	Cursor  *ruleengine.Cursor
	Actions []Action
}

// Evidence 为信号冻结必要字段，不保存整份设备报文。
type Evidence struct {
	Kind, Identifier, Unit, Scope, Source, SecurityKind string
	DedupValues                                         []string
	Sequence, Count, Epoch                              int64
	StateEpoch                                          string
	First, Last, Due, Watermark, Received               time.Time
	MaxGapMillis                                        int64
}

// Action 是一个已提交的工作项及原始交付材料。租约只用于单次认领。
type Action struct {
	Dispatch                    Dispatch
	Intent                      ruleengine.Intent
	View                        ActionView
	Evidence                    Evidence
	Permit                      CommandPermit
	RequestHash                 []byte
	Wire                        []byte
	ModelVersion, ScriptVersion int64
	Synchronous                 *bool `json:",omitempty"`
	NotificationID, RetryID     string
	PreparationFailure          string
	// TransformResult 及其摘要仅保留首份通过固定输出契约并成功提交的脚本结果。
	TransformResult []byte `json:",omitempty"`
	TransformDigest []byte `json:",omitempty"`
	Lease           int64
	Armed           bool
	ReviewRevision  int64
	ReconcileUntil  time.Time
	AttemptID       string
}

// Batch 表示一条消息产生的完整提交清单。
type Batch struct {
	Input          Input
	Items          []Decision
	At             time.Time
	TriggerCommand bool
}

// CommitResult 只在事务已确认时返回，重复请求复用首次结果。
type CommitResult struct {
	Executions []ExecutionView
	Duplicate  bool
}

// Feedback 是下游结果和执行游标之间的持久连接。
type Feedback struct {
	TenantID, ActionID, MID, Consumer, Kind  string
	Digest                                   [32]byte
	Result                                   Result
	Command                                  *CommandFact
	RootMID, CausationMID, DeviceID, RouteID string
	RouteRevision                            int64
	Hop                                      int32
}

// Transition 在对照原执行与动作修订后，原子接管新增动作及后继游标。
type Transition struct {
	Blocked            bool
	BlockReason        string
	Outcome            string
	ValidatedTransform bool
	Original           Action
	Observation        Result
	Execution          Execution
	At                 time.Time
	Advance            bool
}

// LatestObservation 必须同时提供来源产品和经过核验的读取值，供每个不同版本逐个复核。
type LatestObservation struct {
	ProductID string
	Reading   ruleengine.Reading
}

// Projection 只读跨设备证明。按本次求值所需属性合批。
type Projection interface {
	Read(ctx context.Context, tenantID string, fields map[string][]string) (map[string]map[string]LatestObservation,
		error)
}

// Decisions 以全部绑定为单位提交，存储层在事务内先调用 Catalog.Lock，再核对状态修订。
type Decisions interface {
	LoadState(ctx context.Context, key ruleengine.StateKey, validFrom time.Time, digest [32]byte) (Checkpoint, error)
	Committed(ctx context.Context, in Input) (CommitResult, bool, error)
	CommittedHistory(ctx context.Context, in Input, mids []string) (map[string]bool, error)
	Commit(ctx context.Context, b Batch, lock Catalog, targets Destinations) (CommitResult, error)
	Receive(ctx context.Context, f Feedback) error
}

// ExecutionStore 按已授权的对象范围读取，原动作过期不影响已交付事实的查证。
type ExecutionStore interface {
	ManagedActions(ctx context.Context, tenant string, actionIDs []string) (map[string]Dispatch, error)
	CheckExpansion(ctx context.Context, tenant string) error
	ListExecutions(ctx context.Context, q Query) ([]ExecutionView, error)
	ListActions(ctx context.Context, q Query) ([]ActionView, error)
	ListWaits(ctx context.Context, q Query) ([]WaitView, error)
	Action(ctx context.Context, tenantID, actionID string) (Action, error)
	Signal(ctx context.Context, k SignalKey) (SignalRecord, error)
	Retry(ctx context.Context, r RetryRequest, approval RetryApproval) (ActionView, error)
}

// ActionStore 的租约代与动作修订共同阻止失租回写。Arm 在实际 RPC 前持久化不确定性。
type ActionStore interface {
	Claim(ctx context.Context, tenantID, class string, limit int) ([]Action, error)
	Arm(ctx context.Context, a Action) error
	NumberSignal(ctx context.Context, a Action, b Binding, catalog Catalog) (Action, error)
	Progress(ctx context.Context, a Action) (Execution, *Result, error)
	DeferAction(ctx context.Context, a Action, next time.Time, reason string) error
	Apply(ctx context.Context, tr Transition, targets Destinations) error
}

// Store 是事务、计时和对账的持久化端口。
type Store interface {
	Decisions
	ExecutionStore
	ActionStore
	TimerStore
	AggregateStore
	AlarmStore
	ArchiveStore
}

// Destinations 在启动时绑定到独立的发布和接管实现。
type Destinations struct {
	Sink, Subscription Destination
}

// Dependencies 由 server 手动装配，执行状态归 Store 管理。
type Dependencies struct {
	Coverage           Coverage
	Internal, External func(tenantID string) bool
	Store              Store
	Catalog            Catalog
	Clock              clock.Clock
	IDs                idgen.Generator
	Latest             Projection
	Remote             Remote
	Scheduler          Scheduler
	Changes            Changes
	Archive            Archive
	Aggregates         Aggregates
	Metrics            *observe.Metrics
}

// Engine 协调已授权的正式执行，不用于试跑。
type Engine struct {
	Dependencies
	destinations Destinations
}

// New 构造正式引擎，组装方在启动前安装独立转发和订阅实现。
func New(deps Dependencies) *Engine {
	if deps.IDs == nil {
		deps.IDs = idgen.V7{}
	}
	if deps.Clock == nil {
		deps.Clock = clock.Real()
	}
	return &Engine{Dependencies: deps}
}

// SetSink 注入派发端口，仅在服务启动前调用。
func (e *Engine) SetSink(s Destination) { e.destinations.Sink = s }

// SetSubscription 注入托管订阅端口，仅在服务启动前调用。
func (e *Engine) SetSubscription(s Destination) { e.destinations.Subscription = s }

func invalid(msg string) error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, msg)
}

func unknown(msg string) error {
	return errorx.Unavailable(errorx.ReasonUnavailable, msg)
}

func forbidden() error {
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "原动作或持续授权无效")
}

// Conflict 使本轮所有决定回滚，由调用端按同一业务身份重试。
func Conflict() error {
	return errorx.Aborted(errorx.ReasonConflict, "规则检查点或执行修订已改变")
}
