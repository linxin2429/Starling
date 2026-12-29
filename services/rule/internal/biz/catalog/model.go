// Package catalog 管理规则草稿、授权、连续成员段和按可信时间选版的不可变目录。
package catalog

import (
	"time"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Actor 是当前主体。长期授权和签名执行另行复核。
type Actor struct {
	TenantID, ID, Type, AccessKey string
	AppRevision                   int64
	PermissionVersion             int64
	Direct, All                   bool
	Departments                   []string
	Creator                       string
	OrgTreeVersion                int64
	Scope                         int32
}

// Change 绑定一次写入的身份、幂等键及规范化请求摘要。
type Change struct {
	Actor
	Method, RequestID, Reason string
	Digest                    [32]byte
	Expected                  int64
}

// Query 是已解析的管理列表条件。绑定或版本列表限制在一个规则中。
type Query struct {
	Actor
	RuleID, ID, AfterID, VersionID string
	Conditions                     []listing.FilterCondition
	ObservedAt                     time.Time
	Total                          *int64
	Limit, Skip                    int
	Ascending                      bool
}

// Stamp 保存持久身份、编辑修订和审计字段。
type Stamp struct {
	ID, TenantID, Creator, Updater string
	Revision                       int64
	CreatedAt, UpdatedAt           time.Time
}

// Draft 保留通过传输校验的原文和可执行的领域定义，脚本只有摘要。
type Draft struct {
	Raw                  []byte
	Definition           ruleengine.Definition
	Scripts              map[string]string
	Managed              Managed
	RequiredCapabilities []string `json:",omitempty"`
}

// Managed 由受控策略模板生成。时长例外单独编译，数值参数保持稀疏。
type Managed struct {
	PolicyID               string
	Revision, ModelVersion int64
	Dimensions             []workflow.Dimension
	Platform               Platform
	Variants               map[string]ruleengine.Definition
}

// Script 是传输层解析的脚本，源码仅在写入密文期间可用。
type Script struct{ NodeID, Digest, Source string }

// Rule 是稳定身份和可编辑定义。
type Rule struct {
	Stamp
	Kind, DisplayName, Description, ActiveRelease string
	Draft                                         Draft
	Diagnostics                                   []ruleengine.Diagnostic
}

// Binding 指向选择器，保存草稿修订及独立生效状态。
type Binding struct {
	Stamp
	RuleID, DisplayName string
	Selector            Selector
	ActiveRevision      int64
	Enabled             bool
}

// Selector 对显式设备、组并集与产品求交。覆盖只作用于具体设备。
type Selector struct {
	ProductID             string
	All                   bool
	Devices, Groups, Apps []string
	Values                map[string]ruleengine.Value
	Overrides             map[string]map[string]ruleengine.Value
}

// Dependency 记录版本的直接与间接目标，支持反向查证引用。
type Dependency struct {
	Kind, ID string
	Revision int64
}

// Model 固定物模型、设备脚本版本及编译实际使用的字段。
type Model struct {
	// Source 标志发布时该产品属于来源选择器。仅被引用的设备不自动取得来源资格。
	Source bool
	// Signatures 固定每个属性、事件参数或服务输入的类型、单位、数值范围与枚举值。
	Signatures map[string]string
	// Format 与 PublishTopics 属于产品配置修订，和不可变物模型签名分开保存。
	Format                           string
	PublishTopics                    map[string]bool
	ProductID, Digest                string
	Version, ScriptVersion, Revision int64
	Synchronous, Topics              map[string]bool
	EventLevels                      map[string]string
	Fields                           map[string]ruleengine.Field
	Events                           []string
	EventFields                      map[string]map[string]ruleengine.Field
	Writable                         map[string]bool
	Services                         map[string]map[string]ruleengine.Field
}

// Spec 是只读编译输入，不存储编译器内存对象。
type Spec struct {
	Draft          Draft
	Models         map[string]Model
	SourceFields   map[string]ruleengine.Field
	DeviceProducts map[string]string
	Targets        map[string]ruleengine.Target
	References     []Dependency
	Children       map[string]Child
	Risks          map[string]Risk
	Signals        map[string]SignalTarget
}

// Child 是发布时明确固定的子场景入口。
type Child struct {
	RuleID, VersionID, BindingID string
	Revision                     int64
	Spec                         *Spec
}

// Risk 使预检摘要覆盖运维授权清单的修订和设备端重复执行风险。
type Risk struct {
	Revision             int64
	Digest               [32]byte
	MayRepeat, Dangerous bool
}

// Version 是被发布或回滚引用的不可变版本。
type Version struct {
	Stamp
	RuleID string
	Digest [32]byte
	Spec   Spec
}

// Band 分配一个连续有效的状态代，兼容更新沿用前一个相邻段。
type Band struct {
	ID       string
	Digest   [32]byte
	Since    time.Time
	Evidence [32]byte `json:",omitzero"`
}

// Item 冻结一个绑定、默认状态段和稀疏例外。
type Item struct {
	Binding     Binding
	Enabled     bool
	From, Until time.Time
	Bands       map[string]Band
}

// Control 保存场景启停的上游来源与停用前的授权。原始输入、载荷及业务响应均不进入目录。
type Control struct {
	Followers int
	Origin    *workflow.Dispatch
	Resume    map[string]workflow.Grant
}

// Release 的 Items 构成同一规则的一次原子切换。
type Release struct {
	BatchIndex int
	Control    Control
	Stamp
	TaskID, Operation, Reason, State, Failure                     string
	Version                                                       Version
	Items                                                         []Item
	Digest, RequestHash                                           [32]byte
	Grant                                                         workflow.Grant
	Base, Generation, ReadyCount, PreviousRevision, DraftRevision int64
	ExpectedRevision, ActiveRevision, PendingWaitCount            int64
	Sealed                                                        bool
	EffectiveAt                                                   time.Time
}

// Impact 只包含调用者有权读取的影响摘要。
type Impact struct {
	BindingID                                string
	Revision, Devices, Reused, Reset, Cancel int64
	Warnings                                 []string
}

// Preview 是针对目录版本、目标和草稿的预检结果。
type Preview struct {
	Digest      [32]byte
	Diagnostics []ruleengine.Diagnostic
	Permissions []string
	Cost        ruleengine.Cost
	Impact      []Impact
	References  []Dependency
	Complete    bool
}

// Publish 指明目标绑定修订集合。版本 ID 仅用于回滚和受控启停。
type Publish struct {
	Change
	RuleID, VersionID, Operation string
	BindingRevisions             map[string]int64
	Preview                      [32]byte
	CapabilityDigest             [32]byte
	Grant                        workflow.Grant
}

// Task 是公开的任务摘要，请求参数和对象暂存不离开存储层。
type Task struct {
	RuleID                                      string
	Progress                                    int32
	Status                                      []byte
	DifferenceCount, ResultRevision             int64
	ID, TenantID, Kind, Creator, State, Failure string
	ReleaseID, VersionID                        string
	CreatedAt, StartedAt, EndedAt, EffectiveAt  time.Time
	Generation, Reset                           int64
	Canceled                                    bool
}

// Diagnostic 是短期诊断会话及其已经裁剪的轨迹。
type Diagnostic struct {
	Stamp
	RuleID, BindingID, VersionID, DeviceID string
	ExpiresAt                              time.Time
	MaxRecords, UsedRecords, UsedBytes     int64
	Trace                                  []ruleengine.Trace
}

// Fence 对应封闭的旧策略对象及去重元组最后一个信号序号。
type Fence struct {
	ID, ObjectType, ObjectID, Epoch, Segment, GrantID string
	ProductID                                         string
	Platform                                          Platform
	Values                                            []string
	Sequence                                          int64
	Compatible                                        bool
}

// Trigger 是已通过签名或直接用户鉴权的受理请求。
type Trigger struct {
	Change
	RuleID, BindingID, DeviceID, SourceEventID string
	Body                                       []byte
}
