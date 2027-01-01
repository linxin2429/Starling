package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/protocol/alink"
)

// Products 返回配置及其对应版本的校验器。配置错误与物模型错误分开。
type Products interface {
	Resolve(ctx context.Context, keys []string) (map[string]Product, map[string]error)
	Recheck(ctx context.Context, key string) (Product, bool, error)
}

// Scripts 针对相同版本、相同入口的至多 16 条报文执行一次调用。
type Scripts interface {
	Pool(tenantID uuid.UUID) string
	PoolAvailable(pool string) bool
	Decode(ctx context.Context, ref ScriptRef, in []ScriptInput) ([]ScriptOutput, error)
	Encode(ctx context.Context, ref ScriptRef, in []ScriptInput) ([]ScriptOutput, error)
	Transform(ctx context.Context, ref ScriptRef, in []ScriptInput) ([]ScriptOutput, error)
}

// DebounceRef 用会话 epoch 确定登记或取消版本，取消只到上一个 epoch。
type DebounceRef struct {
	TenantID, DeviceID uuid.UUID
	Version            int64
}

// DebounceTimer 是一条离线防抖登记，载荷为断开信封。
type DebounceTimer struct {
	DebounceRef
	FireTime time.Time
	Payload  []byte
}

// ScheduleOutcome 表示这次登记是否需要降级为立即下线。
type ScheduleOutcome uint8

const (
	// Scheduled 包含创建、替换和重复登记。
	Scheduled ScheduleOutcome = iota + 1
	// Superseded 已被较高版本覆盖或取消。
	Superseded
	// QuotaExceeded 为单条登记超出配额。
	QuotaExceeded
)

// Timers 批量提交登记和取消，返回顺序与输入一致。
type Timers interface {
	Schedule(ctx context.Context, timers []DebounceTimer) ([]ScheduleOutcome, error)
	Cancel(ctx context.Context, refs []DebounceRef) error
}

// DeviceRef 是认证前路由键，按名称查得的归属仍需核对。
type DeviceRef struct {
	ProductKey, DeviceName string
}

// SessionResult 是只读会话快照，区分缺失与读取失败。
type SessionResult struct {
	TenantID, DeviceID uuid.UUID
	Found              bool
	Epoch              int64
	Node               string
	ConnectTime        time.Time
	Err                error
}

// Sessions 批量查询注册表。Nodes 返回租约尚未到期的接入节点。
type Sessions interface {
	Lookup(ctx context.Context, devices []DeviceRef) ([]SessionResult, error)
	Nodes(ctx context.Context) ([]string, error)
}

// DedupKey 是以设备为范围的重发键，Bucket 为接收秒数除以 300。
type DedupKey struct {
	TenantID, DeviceID uuid.UUID
	Bucket             int64
	Digest             [8]byte
	Source             [2]byte
}

// DedupHit 区分本信封重投与设备重发。
type DedupHit struct {
	Found, Own bool
	Code       alink.Code
}

// DedupEntry 在全部事件确认后写入去重窗口。
type DedupEntry struct {
	Key  DedupKey
	Code alink.Code
}

// DedupWindow 批量读写设备重发窗口。
type DedupWindow interface {
	Lookup(ctx context.Context, keys []DedupKey) ([]DedupHit, error)
	Record(ctx context.Context, entries []DedupEntry) error
}

// Published 保存事件的确认结果和供实时推送复用的序列化内容。
type Published struct {
	ConfirmedAt time.Time
	Bytes       []byte
	Partition   int
	Sequence    int64
	Err         error
}

// OpenPlan 按原位置独立恢复。已有决定时不允许再次读取产品、脚本或设备重发窗口。
type OpenPlan func(Envelope) (PlanSession, *Decision, error)

// Ingest 在首次业务发布前选择不可变决定，在确认源消息前提交有实序号的完成凭证。
type Ingest interface {
	// OpenPartition 返回本批同分区并发使用的入口。下一批及重投必须重新取得。
	OpenPartition(ctx context.Context, partition int) OpenPlan
	Confirm(ctx context.Context, batch []Completion) []error
}

// PlanSession 限定一条原始上行的代次和第一次读取的关闭边界。所有操作都在本轮时限内。
type PlanSession interface {
	// Select 返回通过边界校验的完整赢家。reply 只在全部事件确认后置为真。
	Select(ctx context.Context, candidate Decision, reply bool) (*Decision, error)
	// Transfer 按选定的目标转存原信封，返回实际获得确认的脚本流序号。
	Transfer(ctx context.Context) (int64, error)
	// Release 归还本轮持有的计划缓冲。
	Release()
}

// Publisher 逐条发布，在时间预算内等待各自的发布确认。
type Publisher interface {
	PublishEvents(ctx context.Context, events []Event) []Published
	Defer(ctx context.Context, envs []Envelope, pool string) []error
}

// Notifier 处理尽力发布的消息，失败由适配器计数。
type Notifier interface {
	// Trace 每个处理批次至多调用一次，traces 保持输入次序。
	Trace(ctx context.Context, traces []MessageTrace)
	Realtime(ctx context.Context, event Event, body []byte)
	Reply(ctx context.Context, reply Reply)
}

// Metrics 仅接收有界的类型和结果，不携带租户或设备标识。
type Metrics interface {
	Latency(ctx context.Context, source string, parent *trace.SpanContext, d time.Duration)
	Stage(ctx context.Context, name string, d time.Duration)
	Points(kind, result string, count int)
	Dedup(hit bool)
	DedupError()
	Debounce(result string)
	Degraded(cause string)
	CancelFailure()
	ScriptRetry(pool, reason string)
	OverloadRejected(pool string)
}
