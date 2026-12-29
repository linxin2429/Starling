package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Transactor 声明租户事务的边界（PG-25，应用账号）。
type Transactor interface {
	// InTx 在租户事务中执行 fn，失败时回滚，发生死锁时可重试。
	// 登记用例在 Insert 有冲突时让 fn 返回 ErrConcurrentCreate，回滚后重做，至多 3 次。
	InTx(ctx context.Context, tenant uuid.UUID, fn func(ctx context.Context) error) error
}

// TimerRepo 读写一个租户的定时器，全部方法只在 Transactor 的事务内工作。
type TimerRepo interface {
	// ClaimIntents 批量占位，返回已提交的回执。只有首次申请的意图需要结算。
	ClaimIntents(ctx context.Context, tenant uuid.UUID, owner string, claims []IntentClaim,
		now time.Time) (map[uuid.UUID]Receipt, error)
	FinishIntents(ctx context.Context, tenant uuid.UUID, owner string, results []Receipt,
		now, retainUntil time.Time) error
	Lock(ctx context.Context, tenant uuid.UUID, owner string, keys []Key) ([]*Timer, error)
	// DecisionTime 在锁齐已有行之后，采样一次同一主库的实际时刻。
	DecisionTime(ctx context.Context, tenant uuid.UUID) (time.Time, error)
	// Insert 返回实际插入的身份；与并发登记冲突的身份不在其中。
	Insert(ctx context.Context, ts []*Timer) ([]Key, error)
	Update(ctx context.Context, ts []*Timer) error
	// EnqueueFired 把已到期版本的到期消息写入 outbox，记录 ID 为 fire_id（第 5.3 节「补投递」）。
	EnqueueFired(ctx context.Context, ts []*Timer) error
	CountPending(ctx context.Context, tenant uuid.UUID, owner string, limit int64) (int64, error)
	DeleteEnded(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, before time.Time) (int64, error)
	DeleteReceipts(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (int64, error)
}

// DueStore 按分片跨租户读取与标记（平台账号，第 8.3 节），每个方法自行开启平台模式的事务。
type DueStore interface {
	// ListDue 首次翻页从主库取截止时间，后续页沿用返回的 Cutoff。
	ListDue(ctx context.Context, shard int, cutoff time.Time, after Cursor, limit int) (DuePage, error)
	NextFireTime(ctx context.Context, shard int) (time.Time, bool, error)
	MarkFired(ctx context.Context, fired []FiredRef, now time.Time) ([]uuid.UUID, error)
	ListEnded(ctx context.Context, shard int, before time.Time, limit int) ([]EndedRef, error)
	ListExpiredReceipts(ctx context.Context, shard, limit int) ([]EndedRef, error)
	CountPending(ctx context.Context, shard int) (int64, error)
}

// FirePublisher 发布一页到期消息，返回与输入同序的结果。
type FirePublisher interface {
	Publish(ctx context.Context, ts []*Timer) []FireResult
}

// NearIndex 是近端到期索引；返回错误时调用方改用缩短的扫描周期，不影响登记与投递的结果。
type NearIndex interface {
	Add(ctx context.Context, es []NearEntry) error
	// Due 返回 shards 中已有到期条目的分片。
	Due(ctx context.Context, shards []int, now time.Time) ([]int, error)
	Trim(ctx context.Context, shard int, cutoff time.Time) error
}

// Members 是副本名单。
type Members interface {
	// Refresh 在 available 为 true 时续期本副本的记录，为 false 时（不能投递或进程退出）删除它，返回刷新后的全部有效副本。
	Refresh(ctx context.Context, available bool) ([]string, error)
}

// DispatchProbe 检查本副本能否投递：读取一个租约键，并在两个连接池上各执行一次轻量查询，任一失败即返回错误。
type DispatchProbe interface {
	Check(ctx context.Context) error
}

// ShardLeases 竞争分片租约。
type ShardLeases interface {
	// Contend 在取得租约时调用 term，失去租约后继续竞争。ctx 取消时等待在途操作、
	// term 返回，并删除本副本持有的租约后才返回。
	Contend(ctx context.Context, shard int, term func(ctx context.Context, l Lease)) error
}

// Lease 是一个任期内的租约。
type Lease interface {
	Revision() uint64
	// Verify 向服务端确认租约仍由本副本持有；每页发布前调用，出错时放弃本页。
	Verify(ctx context.Context) error
}

// OutboxRelay 竞争 outbox.scheduler 租约并发布 outbox 记录，阻塞到 ctx 取消。由分片管理运行，让出全部分片时一并停止。
type OutboxRelay interface {
	Run(ctx context.Context) error
}

// ShardRunner 在一个任期内投递、清理与统计一个分片，阻塞到 ctx 取消，返回各项条数，由分片管理写入审计。
type ShardRunner interface {
	Run(ctx context.Context, shard int, l Lease) ShardStats
}

// ShardAuditor 在平台租户的事务中写分片租约审计（第 8.3 节）；释放原因由分片管理给出：再均衡、退出、失去租约或不能投递。
type ShardAuditor interface {
	Acquired(ctx context.Context, t ShardTerm) error
	Released(ctx context.Context, t ShardTerm, reason ReleaseReason, s ShardStats) error
}

// OperationMetrics 记录登记与取消的指标（S2 使用）。
type OperationMetrics interface {
	// Operation 记录 caller 的 n 条结果为 outcome 的登记或取消。
	Operation(caller string, outcome Outcome, n int)
	IndexError(operation string)
}

// ShardMetrics 记录投递、清理与统计的指标（S3、S4 使用）。
type ShardMetrics interface {
	// Fired 记录 n 条投递结果：published、duplicate、failed 或 stale。
	Fired(result FiredResult, n int)
	// FireDelay 记录一条到期时延（第 5.5 节）；ctx 用于 exemplar。
	FireDelay(ctx context.Context, d time.Duration)
	// Watermark 在取得租约时初始化水位，之后由投递循环更新。
	// 指标在抓取时按当前时间计算滞后。
	Watermark(shard int, t time.Time)
	Pending(shard int, n int64)
	PurgeLag(shard int, d time.Duration)
	IndexDegraded(degraded bool)
	IndexError(operation string)
	// Forget 由分片管理在任期结束时调用，清除该分片的水位、行数与清理滞后。
	Forget(shard int)
}
