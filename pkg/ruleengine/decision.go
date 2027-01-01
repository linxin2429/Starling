package ruleengine

import "time"

// Truth 是按声明顺序短路的四值逻辑。
type Truth string

// Unknown 表示缺证，Invalid 表示表达式或输入错误。
const (
	True    Truth = "TRUE"
	False   Truth = "FALSE"
	Unknown Truth = "UNKNOWN"
	Invalid Truth = "ERROR"
)

// Reading 是一个标量的原始采样和授权读投影。
// 设备属性要求 Eligible 明确合格且模型版本为正，跨设备还须有完整性和同代证明。
type Reading struct {
	Invalid      bool `json:",omitzero"`
	Value        Value
	Unit         string    `json:",omitempty"`
	SampleTime   time.Time `json:",omitzero"`
	ModelVersion int64     `json:",omitzero"`
	Eligible     bool      `json:",omitzero"`
	Complete     bool      `json:",omitzero"`
	Proven       bool      `json:",omitzero"`
	Reason       string    `json:",omitempty"`
}

// Envelope 是宿主核验过租户、对象、来源及原始终态后的输入。
// 用 UTC 原始时刻校验边界。默认根为 MID，因果来自已有受信事件。
type Envelope struct {
	TenantID, ProductID, DeviceID, ObjectID, BindingID string
	MID, RootMID, CausationMID                         string
	Hop                                                int
	Source                                             Source
	EventTime, ReceiveTime                             time.Time
	Fields                                             map[string]Reading
	Groups                                             []string
	EventID, Method, Topic, State, PolicyID            string
	Simulated, Backfill                                bool
	Epoch, Revision, TerminalRevision                  int64
	DeliveryUnconfirmed                                *bool
	WindowStart, WindowEnd                             time.Time
	Quality                                            string
	SampleCount                                        int64
	Correction                                         bool
	SecurityKind                                       string
	Complete, Resolved                                 bool
	Value, Limit                                       int64
}

// Frame 保存本次计算使用的固定参数和跨设备投影。
// Latest 以设备 ID、属性路径索引，ReadTime 是同一批读取的基准。
type Frame struct {
	Params   Parameters
	Latest   map[string]map[string]Reading
	ReadTime time.Time
}

// StimulusKind 是状态推进的原因。
type StimulusKind string

// 到期由持有可信登记结果的宿主生成，不能令设备样例伪造。
const (
	Activate   StimulusKind = "ACTIVATE"
	Observe    StimulusKind = "OBSERVE"
	Wake       StimulusKind = "WAKE"
	Deactivate StimulusKind = "DEACTIVATE"
)

// ReasonSourceGap 是窗口跨越来源缺口后重新计时的诊断原因。
const ReasonSourceGap = "SOURCE_GAP"

// Stimulus 每次只表示一次激活、输入、唤醒或退出。
// GapEnd 是来源缺口的界限，接收时刻晚于它的上报都没有丢失。只随输入和唤醒给出，窗口起点不晚于它时重新计时。
type Stimulus struct {
	Kind          StimulusKind
	Envelope      Envelope
	Now, FireTime time.Time
	Generation    int64
	GapEnd        time.Time
}

// StateKey 标识宿主提交时必须锁定或按修订核对的状态。
type StateKey struct {
	TenantID, BindingID, ObjectType, ObjectID, NodeID, Epoch string
}

// Cause 冻结派生动作所需的因果证据。
type Cause struct {
	MID, RootMID, CausationMID string
	Hop                        int
}

// Observation 是有序窗口中一次已冻结的投影，只保留声明的标量。
type Observation struct {
	Time, Received time.Time
	Cause          Cause
	Values         map[string]Reading `json:",omitempty"`
	Sources        []string           `json:",omitempty"`
}

// Snapshot 是单对象窗口的完整检查点。首次激活由宿主给出 Key 和 ValidFrom。
// 仅保留已提交的结果，Generation 在取消后仍保留历史最大值。
type Snapshot struct {
	// 零值沿用 P3 的 rstate/1，首次提交时由计划确定格式。
	FormatVersion int `json:",omitzero"`
	Key           StateKey
	ValidFrom     time.Time
	// ResumedAt 是最近一次跨越来源缺口后的起点，零值表示没有跨越。它不进入编码，由宿主随修订另行保存，上一版本仍能解码。
	ResumedAt time.Time `json:"-"`
	Revision  int64
	Semantic  [32]byte
	Watermark time.Time
	Queue     []Observation `json:",omitempty"`
	// PossiblyActive 仅继承旧段尚未确认的实例事实，不能替代新段的进入或恢复证据。
	PossiblyActive bool
	// Recovering 标记当前连续段在核实退出条件，与已证实的稳定态分开保存。
	Recovering                                                   bool
	Active, Closed                                               bool
	Start, Last, LastSignal, Deadline, EndPeriod, UncertainUntil time.Time
	FirstCause                                                   Cause
	Evidence                                                     Observation
	Count                                                        int
	Hits                                                         []time.Time
	HitHops                                                      []int `json:",omitempty"`
	Previous                                                     Value
	Epoch                                                        int64
	Connectivity                                                 string
	WindowEnd                                                    time.Time
	FireTime                                                     time.Time
	Generation                                                   int64
}

// TimerIntent 只含登记所必需的代次及计划时刻，取消时 Generation 是取消上界。
type TimerIntent struct {
	Generation int64
	FireTime   time.Time
	Cancel     bool
}

// Intent 是宿主分配业务 ID 前已冻结的派发内容。
// Path 在一次执行内唯一，Result 的恢复与此路径一一对应。
type Intent struct {
	Kind                               ActionKind
	Path, NodeID                       string
	Target, Method, Signal, Completion string
	Revision                           int64
	BindingID, VersionID               string
	Inputs                             map[string]Value
	Cause                              Cause
	EventTime, Deadline, FireTime      time.Time
}

// Trace 是脱敏节点轨迹，避免记录原始值。
type Trace struct {
	NodeID, Path string
	Truth        Truth
	Reason       string
}

// Decision 包含一次输入或回执推进的整个结果，宿主必须原子接管。
// Changed 表示必须保存 Next，Required 表示还须保存决定，即使没有动作。
type Decision struct {
	Next              Snapshot
	Changed, Required bool
	Timer             *TimerIntent
	Actions           []Intent
	Cursor            *Cursor
	Diagnostics       []Diagnostic
	Trace             []Trace
	Nodes             int
	Recovery          bool
	Outcome           string
}

// Receipt 是宿主核实动作身份和业务证据后的回执，Revision 必须单调递增。
// 未知不是失败，不能从未知结果走失败补偿分支。
type Receipt struct {
	Path     string
	Revision int64
	Status   string
	Time     time.Time
	Outputs  map[string]Value
}

// Cursor 冻结执行的所有活动路径、汇合点和等待回执，支持原版本恢复。
type Cursor struct {
	// 零值沿用 P3 的 rcursor/1，恢复时必须与固定版本的计划一致。
	FormatVersion       int `json:",omitzero"`
	PlanDigest          [32]byte
	Cause               Cause
	EventTime, Deadline time.Time
	Params              map[string]Value   `json:",omitempty"`
	Values              map[string]Reading `json:",omitempty"`
	Pending             map[string]Pending `json:",omitempty"`
	Joins               map[string]Barrier `json:",omitempty"`
	Steps               int
	Failed              bool
	Indeterminate       bool
}

// Pending 描述挂起的动作和归属分支。
type Pending struct {
	NodeID, Parent, Branch, Prefix string
	Revision                       int64
	Deadline, FireTime             time.Time
	Values                         map[string]Reading `json:",omitempty"`
}

// Barrier 按分支 ID 记录汇合状态，不依赖收到回执的次序。
type Barrier struct {
	NodeID, Parent, Branch, Prefix string
	Deadline                       time.Time
	Values                         map[string]Reading `json:",omitempty"`
	Status                         map[string]string  `json:",omitempty"`
	Selected                       []string           `json:",omitempty"`
}
