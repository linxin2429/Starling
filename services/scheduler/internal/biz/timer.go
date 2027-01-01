package biz

import (
	"hash/fnv"
	"time"

	"github.com/google/uuid"
)

const (
	// ShardCount 是持久化分片数，变更需要迁移存量行。
	ShardCount = 16
	// MaxDelay 允许登记未来七天内的任务，并为调用方时钟偏差保留一小时。
	MaxDelay = 7*24*time.Hour + time.Hour
	// Retention 是最高版本在到期或取消后的保留时间。
	Retention = 24 * time.Hour
	// NearWindow 是近端索引记录的到期窗口。
	NearWindow = 2 * time.Second
)

// Key 在同一登记方、租户下唯一标识定时器。
type Key struct {
	Kind string
	Name string
}

// Shard 对登记方、租户 UUID 的 16 字节、类型与业务键做带分隔符的 FNV-1a 哈希。
func (k Key) Shard(owner string, tenant uuid.UUID) int {
	h := fnv.New64a()
	// hash.Hash 写入不会失败。分隔符放在字段之间，最后一个字段后没有终止符。
	_, _ = h.Write([]byte(owner))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(tenant[:])
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(k.Kind))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(k.Name))
	x := h.Sum64()
	return int((x ^ (x >> 32)) % ShardCount)
}

// State 是当前最高版本的持久状态。
type State string

const (
	// Pending 表示等待投递。
	Pending State = "pending"
	// Fired 表示消息已收到确认。
	Fired State = "fired"
	// Canceled 表示取消后留下的版本记录。
	Canceled State = "canceled"
)

// Timer 是当前最高版本。FireID 在一次有效登记和随后所有投递之间保持不变。
type Timer struct {
	ID, TenantID                            uuid.UUID
	Owner                                   string
	Key                                     Key
	Shard                                   int
	State                                   State
	Version, CronRevision                   int64
	FireID                                  uuid.UUID
	FireAt, ScheduledAt, EndedAt, UpdatedAt time.Time
	Payload                                 []byte
	TraceParent                             string
}

// DueAt 返回用于测量时延的应投递时间，排除登记前的时间。
func (t *Timer) DueAt() time.Time {
	if t.FireAt.Before(t.ScheduledAt) {
		return t.ScheduledAt
	}
	return t.FireAt
}

// Spec 是一次性登记的内容，只在新版本生效时复制载荷。
type Spec struct {
	TenantID    uuid.UUID
	Key         Key
	Version     int64
	FireAt      time.Time
	Payload     []byte
	TraceParent string
}

// Ref 代表一次取消操作，MaxVersion 为空表示无条件取消。
type Ref struct {
	TenantID   uuid.UUID
	Key        Key
	MaxVersion *int64
}

// Outcome 是单条登记或取消的判定结果，取值同时用于指标标签。
type Outcome string

const (
	// Created 表示首次登记。
	Created Outcome = "created"
	// Replaced 表示替换现有版本。
	Replaced Outcome = "replaced"
	// Unchanged 表示同一版本还未到期，沿用首次登记。
	Unchanged Outcome = "unchanged"
	// Superseded 表示更高版本已存在，或同一版本已到期或已结束。
	Superseded Outcome = "superseded"
	// QuotaExceeded 表示没有可用额度。
	QuotaExceeded Outcome = "quota_exceeded"
	// CancelSucceeded 表示取消成功。
	CancelSucceeded Outcome = "canceled"
	// NotFound 表示没有未结束的定时器，最高版本仍可能变化。
	NotFound Outcome = "not_found"
	// KeptNewer 表示取消未影响更高版本。
	KeptNewer Outcome = "kept_newer"
)

// Result 与单条请求对应，只有生效或重复登记才返回 FireID。
type Result struct {
	Outcome        Outcome
	CurrentVersion int64
	FireID         uuid.UUID
}

// Cursor 是一轮扫描中最后读到的到期时间和行 ID。
type Cursor struct {
	FireAt time.Time
	ID     uuid.UUID
}

// FiredRef 按行与版本共同标记，防止把新登记的版本置为已到期。
type FiredRef struct{ ID, FireID uuid.UUID }

// EndedRef 是可清理的已结束行，删除时仍需再次核对状态和截止时间。
type EndedRef struct {
	ID, TenantID uuid.UUID
	EndedAt      time.Time
}

// NearEntry 只用于提前唤醒分片扫描，不能替代持久化版本。
type NearEntry struct {
	ID, TenantID uuid.UUID
	Shard        int
	DueAt        time.Time
}

// FiredResult 是到期发布和标记结果的指标取值。
type FiredResult string

const (
	// FirePublished 表示正常发布。
	FirePublished FiredResult = "published"
	// FireDuplicate 表示消息命中服务端去重窗口。
	FireDuplicate FiredResult = "duplicate"
	// FireFailed 表示发布未成功。
	FireFailed FiredResult = "failed"
	// FireStale 表示发布后未能标记对应行。
	FireStale FiredResult = "stale"
)

// FireResult 表示一条发布结果。Unavailable 指示整个依赖故障，应暂停翻页并退避。
type FireResult struct {
	Duplicate, Unavailable bool
	Err                    error
}

// ShardTerm 唯一标识一个分片租约周期。
type ShardTerm struct {
	Instance  string
	Shard     int
	Revision  uint64
	StartedAt time.Time
}

// ShardStats 汇总一个任期内标记成功、投递失败和清理的条数。
type ShardStats struct {
	Fired, Failed, Purged       int64
	CronScanned, RequestsPurged int64
}

// ReleaseReason 记录结束任期的原因，写入平台审计。
type ReleaseReason string

const (
	// Rebalanced 表示让出多余分片。
	Rebalanced ReleaseReason = "rebalanced"
	// Shutdown 表示进程退出。
	Shutdown ReleaseReason = "shutdown"
	// LeaseLost 表示续约失败。
	LeaseLost ReleaseReason = "lease_lost"
	// DispatchUnavailable 表示本副本连续不能投递。
	DispatchUnavailable ReleaseReason = "dispatch_unavailable"
)
