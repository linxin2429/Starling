// Package biz 编排同一租户、来源和版本的一批脚本调用，控制准入、时限和失败隔离。
package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// 契约中的固定上限，单次调用都受整批预算约束。
const (
	MaxSource      = 128 << 10
	MaxPayload     = 256 << 10
	MaxBatchOutput = 16 << 20
	MaxMessage     = 256
	MaxTopic       = 256
	MaxItems       = 256
	MaxRuleItems   = 16
	MaxRuleInput   = 7 << 19
	ExecutionTime  = 50 * time.Millisecond
	HardTimeout    = 100 * time.Millisecond
	MaxWallTime    = 250 * time.Millisecond
	BatchTimeout   = 1500 * time.Millisecond
)

// Key 唯一标识一个不可变的已发布版本。产品键与规则键互斥，草稿不含版本。
type Key struct {
	TenantID, ProductID uuid.UUID
	Version             int64
	RuleID, VersionID   uuid.UUID
	NodeID              string
	SourceSHA256        [32]byte
}

// IsRule 判断是否为独立规则脚本键。
func (k Key) IsRule() bool { return k.RuleID != uuid.Nil }

// ValidRule 校验缓存键和来源互斥性，防止草稿从已发布缓存取值。
func (k Key) ValidRule(draft bool) bool {
	if !k.IsRule() || k.TenantID == uuid.Nil || k.ProductID != uuid.Nil || k.Version != 0 ||
		k.NodeID == "" || len(k.NodeID) > 32 {
		return false
	}
	return (k.VersionID == uuid.Nil) == draft && (k.SourceSHA256 == [32]byte{}) == draft
}

// Source 是已核对内容的脚本源码。
type Source struct {
	Code string
}

// Function 是一次请求调用的脚本入口。
type Function uint8

// 前三个入口与产品协议枚举顺序一致。RuleTransform 只由规则专池调用。
const (
	Decode Function = iota + 1
	Encode
	Transform
	RuleTransform
)

// String 返回入口函数名。
func (f Function) String() string {
	switch f {
	case Decode:
		return "rawDataToProtocol"
	case Encode:
		return "protocolToRawData"
	case Transform:
		return "transformPayload"
	case RuleTransform:
		return "transform"
	default:
		return "unknown"
	}
}

// Input 是一条输入，ID 仅供服务端响应关联，脚本不可见。
type Input struct {
	ID, Topic string
	Data      []byte
}

// Batch 只含一种入口，Draft 非空时为草稿。
type Batch struct {
	Key      Key
	Function Function
	Inputs   []Input
	Draft    *Source
	Bytes    int
	Started  time.Time
}

// Status 是一条输入的最终执行结果。
type Status uint8

// 输出状态与公开枚举一一对应。
const (
	OK Status = iota + 1
	Exception
	Timeout
	OutputInvalid
	OutputTooLarge
	CompileFailed
)

// 失败原因用于内部分类，禁止附带脚本产出的文本。
const (
	ReasonException   = "exception"
	ReasonTimeout     = "timeout"
	ReasonMemory      = "memory"
	ReasonCrash       = "crash"
	ReasonInvalid     = "output_invalid"
	ReasonTooLarge    = "output_too_large"
	ReasonBatchOutput = "batch_output"
	ReasonBatchBudget = "batch_budget"
)

// Result 是一次执行结果。Implemented 按入口顺序表示顶层正常结束时已经定义的入口。
type Result struct {
	Status      Status
	Data        []byte
	Message     string
	Reason      string
	Duration    time.Duration
	Implemented []Function
}

// SourceProvider 返回已发布脚本的源码，返回前必须校验版本与摘要。
type SourceProvider interface {
	Load(ctx context.Context, key Key, fn Function) (Source, error)
}

// Engine 管理执行子进程，等待空闲进程直至准备时间耗尽。
type Engine interface {
	Acquire(ctx context.Context, key Key, fn Function) (Session, error)
}

// Session 是一个批独占的槽位。子进程意外退出后，同批的下一条输入在替换的子进程中执行。
type Session interface {
	Load(ctx context.Context, key *Key, src Source) error
	// Run 执行 in 并返回它的结果。next 是同批随后的输入，实现可以提前送给子进程，
	// 调用方须按同样的次序逐条调用。
	Run(ctx context.Context, fn Function, in Input, next []Input) (Result, error)
	Used() time.Duration
	// Release 立即返回，槽位再次可用或首次补充失败时恰好一次调用 done。
	Release(done func())
}

// Signals 在边界记录度量与日志，所有标识符只用于日志。
type Signals interface {
	QueueWait(ctx context.Context, elapsed time.Duration)
	Rejection(key Key, fn Function, reason string)
	Execution(ctx context.Context, result Result)
	Circuit(key Key, fn Function, open bool, category, reason string)
	Draft(result string)
}
