// Package ingest 把一个消费批次规划为按库、超级表和列集合分组的覆盖写，并把每行结果还原到原消息。
package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// 写入端口使用这些哨兵区分消息错误、可丢弃历史、结构滞后和基础设施故障。
var (
	ErrInvalid     = errors.New("非法的时序记录")
	ErrExpired     = errors.New("采样时间早于保留期")
	ErrMismatch    = errors.New("时序表结构滞后")
	ErrUnavailable = errors.New("时序写入不可用")
)

// Device 是不可变的标签集合。
type Device struct{ TenantID, ProductID, DeviceID uuid.UUID }

// JSON 区分结构体和数组与普通文本。
type JSON string

// Point 是一次有独立采样时间的属性值。
type Point struct {
	ID       string
	Time     time.Time
	Value    any
	Eligible *bool
}

// Source 是 processor 已冻结、接收端核过代次的原始上行坐标。
type Source struct {
	Epoch     uuid.UUID
	Partition int32
	Sequence  int64
}

// Line 保留单个投递中每条设备日志的行键与列值。
type Line struct {
	Mid    uuid.UUID
	At     time.Time
	Values map[string]any
}

// Message 已经过传输层校验。属性使用 Points，固定表使用 Stable、At 和 Values。
// 指令的 Mid 为 command_mid，At 为创建时间；模拟消息只保留追踪记录。
type Message struct {
	Device
	Mid                          uuid.UUID
	Received, At                 time.Time
	Stable                       string
	Values                       map[string]any
	Version, Revision            int64
	Points                       []Point
	Lines                        []Line
	Simulated, Backfill, NoWrite bool
	Unproven                     bool // 旧来源或缺位只能按原用途入库，不可确认进度。
	Source                       *Source
	RuleID                       uuid.UUID
	WireDigest                   [sha256.Size]byte
	Invalid                      error
}

// Part 保留合并前的单条消息和实际提供的列，便于按来源拆开坏行。
type Part struct {
	Index  int
	Values map[string]any
}

// Row 是一个幂等覆盖写的完整行。Values 不含 ts，固定表含 mid。
type Row struct {
	Device
	RuleID   uuid.UUID
	Target   schema.Target
	At       time.Time
	Mid      uuid.UUID
	Revision int64
	Values   map[string]any
	Parts    []Part
}

// Batch 只含一种绑定语句，Columns 的第一列始终为 ts。
type Batch struct {
	Target  schema.Target
	Columns []string
	Rows    []Row
	Bytes   int
}

// Router 按接收时间返回设备的目标库。
type Router interface {
	Select(ctx context.Context, tenantID uuid.UUID, at time.Time) (route.Database, error)
}

// Schemas 返回声明字段与列的映射，且版本不低于消息。
type Schemas interface {
	ForWrite(ctx context.Context, key schema.Key, version int64, ids []string) (schema.Directory, error)
}

// Planner 把合法消息拆成完整的行；一条消息若含非法字段，不写该消息的其他字段。
type Planner struct {
	Clock      clock.Clock
	Routes     Router
	Schemas    Schemas
	Models     ModelGuard
	Trace, Ops route.Database
}

// ExtensionID 保留源 UUIDv7 的 48 位时间戳，其余 74 位取带域分隔和原标识符的摘要前缀。
func ExtensionID(src uuid.UUID, id string) uuid.UUID {
	buf := make([]byte, 0, len("iot-prop-ext")+16+len(id))
	buf = append(buf, "iot-prop-ext"...)
	buf = append(buf, src[:]...)
	sum := sha256.Sum256(append(buf, id...))
	hi, lo := binary.BigEndian.Uint64(sum[:8]), binary.BigEndian.Uint64(sum[8:16])
	binary.BigEndian.PutUint16(src[6:8], 0x7000|uint16(hi>>52))
	binary.BigEndian.PutUint64(src[8:], 0x8000000000000000|(hi<<12|lo>>52)>>2)
	return src
}

// Outcome 是一条消息跨组归并后的结果，按优先级递增。
type Outcome uint8

// 消费结果；只有 Retry 和 Held 需要重新处理。
const (
	Skipped Outcome = iota
	Expired
	Written
	Retry
	Held
	Invalid
)

// String 返回指标标签。
func (o Outcome) String() string {
	return [...]string{"skipped", "expired", "written", "retry", "held", "invalid"}[o]
}

// Result 只在需要进入死信或重试时携带错误。
type Result struct {
	Outcome                 Outcome
	Discarded               int       // 接收时已不在承诺保留范围内的点数。
	RawThrough              time.Time // 本条放弃的原始属性或事件中最晚时刻的下一毫秒。
	Err                     error
	Mirror                  bool
	RawFailed, MirrorFailed bool
}

func (r *Result) discardRaw(at time.Time) {
	r.Discarded++
	end := at.UTC().Truncate(time.Millisecond).Add(time.Millisecond)
	if end.After(r.RawThrough) {
		r.RawThrough = end
	}
}

func failure(err error) Result {
	if errors.Is(err, ErrInvalid) || errors.Is(err, schema.ErrProductNotFound) ||
		errors.Is(err, schema.ErrUnknownProperty) {
		return Result{Outcome: Invalid, Err: err}
	}
	if errors.Is(err, ErrExpired) {
		return Result{Outcome: Expired}
	}
	return Result{Outcome: Retry, Err: err}
}

// combineRows 对同一条消息的所有必需行使用同一规则，避免拆批、二分重试改变最终结论。
// 只要有一行在规划后跨过 KEEP 边界，其他已写行就不能证明整条消息写入完成。
func (r Result) combineRows(next Result) Result {
	if r.Outcome == Expired && next.Outcome == Written {
		return r
	}
	if next.Outcome > r.Outcome || r.Outcome == Written && next.Outcome == Expired {
		return next
	}
	return r
}

func (r Result) withBatch(next Result, mirror bool) Result {
	both := r.combineRows(next)
	both.Discarded, both.RawThrough = r.Discarded, r.RawThrough
	both.Mirror = r.Mirror || mirror
	both.RawFailed = r.RawFailed || (!mirror && next.Outcome != Written)
	both.MirrorFailed = r.MirrorFailed || (mirror && next.Outcome != Written)
	return both
}
