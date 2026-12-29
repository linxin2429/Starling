// Package ruleengine 提供无 I/O 的规则编译、候选索引、窗口判定、分支恢复与试跑。
// 调用者提供已授权的投影、不可变发布版本、时钟及已提交快照，并负责持久化返回的全部意图。
package ruleengine

import "time"

// Type 保留物模型的标量语义。Duration 与 Date 的底层数值均为毫秒。
type Type string

// 可进入表达式的标量以及只能原样投影的资源引用。
const (
	Int      Type = "INT"
	Double   Type = "DOUBLE"
	Bool     Type = "BOOL"
	Text     Type = "TEXT"
	Enum     Type = "ENUM"
	Date     Type = "DATE"
	Duration Type = "DURATION"
	Resource Type = "RESOURCE"
)

// Value 是带明确类型的一个值。零值表示无值，不等于 false、0 或空串。
type Value struct {
	Type   Type
	Int    int64   `json:",omitzero"`
	Double float64 `json:",omitzero"`
	Bool   bool    `json:",omitzero"`
	Text   string  `json:",omitempty"`
}

// Field 描述受信投影中一个标量的类型、单位与枚举范围。
type Field struct {
	Type    Type
	Unit    string
	Members []int64
}

// Parameter 定义不可改变图结构的参数槽，数值上下界均包含端点。
type Parameter struct {
	Key string
	Field
	Required          bool
	Default, Min, Max *Value
	Choices           []Value
}

// Parameters 记录合并后的槽值和来源，不随模板在绑定间共享。
type Parameters struct {
	Values  map[string]Value
	Sources map[string]string
	// Evidence 为宿主冻结的本绑定观测签名，不能由规则参数或表达式指定。
	Evidence [32]byte `json:",omitzero"`
}

// Source 是宿主已经核实的事件种类。
type Source string

// 触发入口。Security 仅托管绑定可用，Child 仅接收固定版本子调用。
const (
	Property  Source = "PROPERTY"
	Event     Source = "EVENT"
	Status    Source = "STATUS"
	Command   Source = "COMMAND"
	Raw       Source = "RAW"
	Alarm     Source = "ALARM"
	Manual    Source = "MANUAL"
	Webhook   Source = "WEBHOOK"
	Cron      Source = "CRON"
	Aggregate Source = "AGGREGATE"
	Security  Source = "SECURITY"
	Child     Source = "CHILD"
)

// Trigger 是单一入口的匹配约束。Fields 只包含触发字段，读取字段另行声明。
type Trigger struct {
	Kind                                      Source
	Fields                                    []string
	Primary, EventID, Method, Topic, PolicyID string
	States                                    []string
	Historical                                bool
	Cron                                      CronSpec
	Aggregate                                 AggregateSpec
	SecurityKind                              string
}

// CronSpec 以调度端固定的时区数据库解释计划时刻。
type CronSpec struct {
	Expression, TimeZone, TZDBVersion, MisfirePolicy string
}

// AggregateSpec 只允许对已结束的窗口进行单属性受限聚合。
type AggregateSpec struct {
	PropertyID, Function string
	Width                time.Duration
	MinSamples           int64
}

// ReadKind 描述单个别名所对应的可信来源。
type ReadKind string

// 各种来源只向求值器暴露显式声明的标量。
const (
	Point  ReadKind = "POINT"
	Latest ReadKind = "LATEST"
	Period ReadKind = "PERIOD"
	Output ReadKind = "OUTPUT"
)

// Read 显式声明只读来源以及新鲜度或同次观测的采样时间容差。
type Read struct {
	Alias string
	Field
	Kind           ReadKind
	Path, DeviceID string
	MaxAge         time.Duration
	Tolerance      *time.Duration
	Calendar       Calendar
}

// Calendar 约束每周反复生效的本地分钟区间。没有区间表示全天生效。
type Calendar struct {
	TimeZone, TZDBVersion string
	Intervals             []Interval
}

// Interval 按本地星期取左闭右开区间，结束分钟小于起点时跨日。
type Interval struct {
	Day        time.Weekday
	Start, End int
}

// Guard 给出日历及业务准入限额，令牌由宿主和业务状态同事务结算。
type Guard struct {
	Calendar Calendar
	Cooldown time.Duration
	Rate     int
}

// Definition 是传输层校验并解析后的一个版本的规则逻辑。
type Definition struct {
	FormatVersion int
	Trigger       Trigger
	Parameters    []Parameter
	Reads         []Read
	Nodes         []Node
	EntryID       string
	Guard         Guard
}

// Node 的配置必须且只能提供一种。
type Node struct {
	ID        string
	Version   int
	Branch    *Branch
	Fork      *Fork
	Join      *Join
	Map       *Mapping
	Window    *Window
	Transform *Transform
	Action    *Action
	Stop      *Stop
}

// Stop 是无后继终点。
type Stop struct{ Reason string }

// Case 是一个具名出口，条件按声明顺序求值。
type Case struct{ ID, When, Next string }

// Branch 有序选择首个或全部命中项。
type Branch struct {
	Mode              string
	Cases             []Case
	Otherwise, JoinID string
}

// Fork 并行区域在首个分支开始前冻结分支集合，分支不得带条件。
type Fork struct {
	Paths  []Case
	JoinID string
}

// Join 只等待配对区域中实际选择的分支。
type Join struct {
	SourceID, Mode  string
	Timeout         time.Duration
	Next, OnFailure string
}

// Assignment 将一个经静态验证的投影、常量或标量表达式绑定到命名字段。
type Assignment struct {
	Key string
	Field
	Expression string
	Literal    *Value
}

// Mapping 将纯计算输出写到该节点独有的名称空间中。
type Mapping struct {
	Outputs []Assignment
	Next    string
}

// Transform 仅描述独立脚本执行器的固定版本调用及其强类型输入输出。
type Transform struct {
	Script, Digest  string
	Inputs          []Assignment
	Outputs         map[string]Field
	Timeout         time.Duration
	Next, OnFailure string
}

// Operator 描述按对象隔离的状态算子。
type Operator string

// 窗口种类。SecurityWindow 仅按可信完整桶推进。
const (
	Hold           Operator = "HOLD"
	Quiet          Operator = "QUIET"
	LastInPeriod   Operator = "LAST_IN_PERIOD"
	Consecutive    Operator = "CONSECUTIVE"
	CountIn        Operator = "COUNT_IN"
	Change         Operator = "CHANGE"
	Missing        Operator = "MISSING"
	Offline        Operator = "OFFLINE"
	SecurityWindow Operator = "SECURITY"
)

// Window 保留一个有序算子。Lateness 未指定时为五秒，显式零允许安全的直接计算。
type Window struct {
	Kind                      Operator
	Lateness                  *time.Duration
	LastReads                 []string
	Enter, Exit, When, Cancel string
	EnterFor                  time.Duration
	ExitFor                   time.Duration
	MaxGap                    time.Duration
	RepeatAfter               time.Duration
	Width                     time.Duration
	FirstGrace                time.Duration
	Count                     int
	Alias, Direction          string
	Epsilon                   float64
	OnEnter, OnExit           string
}

// ActionKind 是可由宿主可靠接管的动作类型。
type ActionKind string

// 仅白名单中的动作可产生派发意图。
const (
	SetProperty   ActionKind = "SET_PROPERTY"
	InvokeService ActionKind = "INVOKE_SERVICE"
	PublishTopic  ActionKind = "PUBLISH_TOPIC"
	M2M           ActionKind = "M2M"
	Notify        ActionKind = "NOTIFY"
	Signal        ActionKind = "SIGNAL"
	ManagedSignal ActionKind = "MANAGED_SIGNAL"
	Delay         ActionKind = "DELAY"
	CallScene     ActionKind = "CALL_SCENE"
	EnableScene   ActionKind = "ENABLE_SCENE"
	DisableScene  ActionKind = "DISABLE_SCENE"
	Sink          ActionKind = "SINK"
	Subscription  ActionKind = "SUBSCRIPTION"
	Script        ActionKind = "SCRIPT"
)

// Action 固定目标与修订，输入表达式不能覆盖资源身份。
type Action struct {
	Kind                               ActionKind
	Target, Method, Signal, Completion string
	Revision                           int64
	BindingID, VersionID               string
	Inputs                             []Assignment
	Delay                              time.Duration
	// Timeout 限制动作完成时间。通知单独表示发起发送的有效期，零值由宿主取一小时。
	Timeout         time.Duration
	Next, OnFailure string
}

// 已获许可的通知在发送期限后仍可能得到投递结论，恢复只受分支与总执行截止约束。
func (a Action) completionTimeout() time.Duration {
	if a.Kind == Notify {
		return 0
	}
	return a.Timeout
}

// Target 为宿主核实的一个目标版本及其可证明的完成条件。
type Target struct {
	Revision int64
	Inputs   map[string]Field
	// Projection 非空映射将输出名绑定到获准的原始路径或 out.<节点>.<字段>，空表拒绝所有字段。
	Projection map[string]string
	// OptionalInputs 仅对审批过的投影生效，缺失时省略，由目标按固定版本配置处理。
	OptionalInputs map[string]bool
	CanComplete    bool
	Child          *Plan
}

// Schema 是编译时固定的模型、目标和其他规则的依赖视图。
// 非空投影表为封闭集合，缺项视为未获准访问。
type Schema struct {
	Fields       map[string]Field
	Devices      map[string]map[string]Field
	Targets      map[string]Target
	RuleID       string
	Dependencies map[string][]string
	Snapshot     DependencySnapshot
}

// Capabilities 是宿主授予的编译能力。Enabled 非空时采用显式白名单。
type Capabilities struct {
	Managed, Historical, RequireSchema bool
	Enabled                            map[ActionKind]bool
}

// Cost 为展开分支及子调用后必要的最坏情况预算。
type Cost struct {
	Nodes, Edges, Depth, Width, Actions, Expressions int
	Duration                                         time.Duration
}

// Diagnostic 提供稳定的排障原因与位置；不含原文和凭据。
type Diagnostic struct {
	NodeID, Path, Reason string
	Offset               int
	Truncated            bool
}
