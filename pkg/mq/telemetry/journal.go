package telemetry

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// ErrFenced 表示分区已被其他副本接管。持有者必须立即停止，不能再提交位置。
var ErrFenced = errors.New("telemetry: 分区归属已变化")

// LeaseTTL 是归属的有效期。持有者每秒续租，超过它没有续租时其他副本可以接管。
const LeaseTTL = 10 * time.Second

// Claim 是一次认领。Revision 在每次认领时加一，提交时必须仍然相同。
type Claim struct {
	Reader    string
	Partition int
	Owner     uuid.UUID
	Revision  int64
	// Position 是认领时已处理到的帧序号。
	Position uint64
	// StreamSince 是登记时标准化日志的创建时间，用于发现同名重建。
	StreamSince time.Time
}

// Open 是一条未决：帧中有记录转存到重试流，还没有结论。
type Open struct {
	Frame    uint64
	RetrySeq uint64
	Tenants  []uuid.UUID
}

// Record 定位一条未决。
type Record struct {
	Reader    string
	Partition int
	Frame     uint64
}

// Attempt 是一次重试开始时的状态。Count 包含本次。
type Attempt struct {
	Count  int
	Closed bool
}

// Stray 是长时间没有结论的未决，供维护任务核对重试流中是否还有对应的消息。
type Stray struct {
	Record
	Open
}

// Journal 保存读者的位置、归属与未决。位置和未决必须在同一个事务中更新，否则退出时会漏记未决，
// 或留下永远不关闭的未决。时间一律以数据库时钟为准。
type Journal interface {
	// Beat 登记副本在线，返回该读者的在线副本数。
	Beat(ctx context.Context, reader string, owner uuid.UUID) (int, error)
	// Claim 认领一个无人持有或租约已过期的分区。分区由他人持有时返回 nil。缺少位置记录时返回 ErrUnregistered。
	Claim(ctx context.Context, reader string, partition int, owner uuid.UUID) (*Claim, error)
	// Commit 核对归属后推进位置、登记未决并续租。position 与原值相同时只续租。已有结论的未决不会重新打开。
	Commit(ctx context.Context, c *Claim, position uint64, open []Open) error
	// Release 立即让出分区。
	Release(ctx context.Context, c *Claim) error

	// Unresolved 返回一个分区的未决数。
	Unresolved(ctx context.Context, reader string, partition int) (int, error)
	// Begin 在每次重试前把次数加一。先加后做，反复使进程退出的坏记录也会用尽次数。
	Begin(ctx context.Context, r Record) (Attempt, error)
	// Refund 归还一次没有实际尝试的计数，用于依赖故障。
	Refund(ctx context.Context, r Record) error
	// Close 关闭未决并留下标记。重试可能早于登记完成，没有标记时之后的登记会再次打开它。
	Close(ctx context.Context, r Record) error
	// Strays 返回打开超过 age 的未决，至多 limit 条。
	Strays(ctx context.Context, reader string, age time.Duration, limit int) ([]Stray, error)
	// Sweep 删除关闭超过 age 的标记和长期离线的副本登记。
	Sweep(ctx context.Context, reader string, age time.Duration) error
	// Opened 返回未决数和最早的登记时间。
	Opened(ctx context.Context, reader string) (count int64, oldest time.Time, err error)
}

// share 返回一个副本应持有的分区数。
func share(partitions, live int) int {
	live = max(live, 1)
	return (partitions + live - 1) / live
}
