// Package inbox 提供消费端去重（MQ-33～MQ-35）。
//
//   - Store：键值型去重，Valkey 与内存两种实现，满足 mq.Deduper，可直接配置到 mq.ConsumerSpec.Dedup；
//     适用于副作用不在 PostgreSQL 中的处理（先执行副作用、成功后登记，并要求下游幂等）。
//     每个键有两种状态：「处理中」（Acquire 以原子脚本登记，带租期）与「已完成」（Complete 登记，保留去重期），
//     处理中的消息由消费者稍后重投，已完成的消息直接确认，两者互不混淆。
//   - MarkTx：PostgreSQL mq_inbox 表的事务内去重，与业务数据在同一事务中提交，适用于副作用在 PostgreSQL 中的处理。
//     表结构见 mq/outbox 的嵌入 DDL，过期记录由 outbox.Relay 定期清理。
package inbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// DefaultPrefix 是 Valkey 去重键的默认前缀（需在 Valkey ACL 中授予该前缀的读写权限）。
const DefaultPrefix = "iot:ib:"

// Valkey 中键的取值：处理中与已完成。
const (
	valueInProgress = "p"
	valueDone       = "d"
)

// acquireScript 的返回状态。
const (
	acquireOK   = 1
	acquireDone = 2
	acquireBusy = 3
)

// minInProgress 是「处理中」时返回的最小剩余租期：租约恰好在两次查询之间到期时仍按处理中返回。
const minInProgress = time.Millisecond

// Store 是键值型去重存储。
type Store interface {
	// Acquire 原子地以 lease 为租期登记「处理中」。acquired 为 true 表示键不存在（或已过期）并已取得租约；
	// 为 false 时键已存在：inProgress 大于 0 表示另一次处理仍持有租约（值为剩余租期），等于 0 表示已处理完成。
	Acquire(ctx context.Context, key string, lease time.Duration) (acquired bool, inProgress time.Duration, err error)
	// Complete 把 key 登记为「已完成」并保留 ttl（覆盖处理中的租约）。
	Complete(ctx context.Context, key string, ttl time.Duration) error
	// Release 删除 key，使后续重投可以再次处理。
	Release(ctx context.Context, key string) error
}

// ErrInvalidTTL 表示 ttl 不是正数。
var ErrInvalidTTL = errors.New("inbox: ttl 必须为正")

// Valkey 是基于 Valkey 的去重存储。Acquire 以 Lua 脚本原子执行（需要 Valkey ACL 授予 EVAL / EVALSHA）。
type Valkey struct {
	client redis.UniversalClient
	prefix string
}

var _ Store = (*Valkey)(nil)

// acquireScript 原子地完成「不存在则登记处理中、已存在则返回原值与剩余租期」：
// 返回 {acquireOK, 0} 表示取得租约；{acquireDone, 0} 表示已完成；{acquireBusy, pttl} 表示处理中
// （pttl 为剩余毫秒，键没有过期时间时为 -1，即将到期时可能为 0）。
// 读值与读租期在同一脚本中执行，避免在两次查询之间被 Complete 覆盖而把「已完成」的保留期误当作租期。
var acquireScript = redis.NewScript(`
local old = redis.call('GET', KEYS[1])
if not old then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return {1, 0}
end
if old ~= ARGV[1] then
  return {2, 0}
end
return {3, redis.call('PTTL', KEYS[1])}
`)

// NewValkey 创建 Valkey 去重存储；prefix 为空时使用 DefaultPrefix。
func NewValkey(client redis.UniversalClient, prefix string) *Valkey {
	if prefix == "" {
		prefix = DefaultPrefix
	}
	return &Valkey{client: client, prefix: prefix}
}

// Acquire 以 Lua 脚本原子执行：键不存在时以 lease 为租期登记「处理中」并取得租约；
// 已存在时，原值为「处理中」则返回剩余租期，否则视为已完成。
func (v *Valkey) Acquire(ctx context.Context, key string, lease time.Duration) (bool, time.Duration, error) {
	if lease <= 0 {
		return false, 0, ErrInvalidTTL
	}
	ms := max(lease.Milliseconds(), 1)
	res, err := acquireScript.Run(ctx, v.client, []string{v.prefix + key}, valueInProgress, ms).Int64Slice()
	if err != nil {
		return false, 0, fmt.Errorf("inbox: 登记 %s: %w", key, err)
	}
	if len(res) != 2 {
		return false, 0, fmt.Errorf("inbox: 登记 %s: 脚本返回 %d 个值，期望 2 个", key, len(res))
	}
	switch res[0] {
	case acquireOK:
		return true, 0, nil
	case acquireDone:
		return false, 0, nil // 已完成（含旧版本写入的其他取值）
	case acquireBusy:
		// 处理中：剩余租期为负（键没有过期时间）或不足 1ms 时仍按处理中返回最小剩余租期。
		return false, max(time.Duration(res[1])*time.Millisecond, minInProgress), nil
	default:
		return false, 0, fmt.Errorf("inbox: 登记 %s: 脚本返回未知状态 %d", key, res[0])
	}
}

// Complete 执行 SET key d PX ttl。
func (v *Valkey) Complete(ctx context.Context, key string, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	if err := v.client.Set(ctx, v.prefix+key, valueDone, ttl).Err(); err != nil {
		return fmt.Errorf("inbox: 登记 %s: %w", key, err)
	}
	return nil
}

// Release 执行 DEL key。
func (v *Valkey) Release(ctx context.Context, key string) error {
	if err := v.client.Del(ctx, v.prefix+key).Err(); err != nil {
		return fmt.Errorf("inbox: 删除 %s: %w", key, err)
	}
	return nil
}

// Memory 是进程内去重存储（单实例部署、边缘场景与测试使用）。并发安全。
type Memory struct {
	mu      sync.Mutex
	clock   clock.Clock
	entries map[string]memEntry
	ops     int
}

// memEntry 是一条登记：过期时间与是否已完成。
type memEntry struct {
	exp  time.Time
	done bool
}

var _ Store = (*Memory)(nil)

// sweepEvery 表示每执行多少次写操作做一次全量过期清理。
const sweepEvery = 1024

// NewMemory 创建内存去重存储；c 为 nil 时使用系统时钟。
func NewMemory(c clock.Clock) *Memory {
	if c == nil {
		c = clock.Real()
	}
	return &Memory{clock: c, entries: make(map[string]memEntry)}
}

// Acquire 登记「处理中」：未登记或已过期时取得租约。
func (m *Memory) Acquire(_ context.Context, key string, lease time.Duration) (bool, time.Duration, error) {
	if lease <= 0 {
		return false, 0, ErrInvalidTTL
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	m.maybeSweep(now)
	if e, ok := m.entries[key]; ok && now.Before(e.exp) {
		if e.done {
			return false, 0, nil
		}
		return false, max(e.exp.Sub(now), minInProgress), nil
	}
	m.entries[key] = memEntry{exp: now.Add(lease)}
	return true, 0, nil
}

// Complete 登记「已完成」。
func (m *Memory) Complete(_ context.Context, key string, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	m.maybeSweep(now)
	m.entries[key] = memEntry{exp: now.Add(ttl), done: true}
	return nil
}

// Release 删除 key。
func (m *Memory) Release(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.entries, key)
	return nil
}

// Len 返回未过期的登记数。
func (m *Memory) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	n := 0
	for _, e := range m.entries {
		if now.Before(e.exp) {
			n++
		}
	}
	return n
}

// maybeSweep 摊还地清理过期记录，避免内存无限增长；调用方需持有锁。
func (m *Memory) maybeSweep(now time.Time) {
	m.ops++
	if m.ops < sweepEvery {
		return
	}
	m.ops = 0
	for k, e := range m.entries {
		if !now.Before(e.exp) {
			delete(m.entries, k)
		}
	}
}

// MarkTx 在业务事务中登记 (consumer, mid)：首次登记返回 true，应执行副作用；返回 false 表示已处理过，
// 直接 ack 即可（MQ-34）。登记与副作用随事务一起提交或回滚。
func MarkTx(ctx context.Context, tx *gorm.DB, consumer string, mid uuid.UUID) (bool, error) {
	res := tx.WithContext(ctx).Exec(
		`INSERT INTO mq_inbox (consumer, mid) VALUES (?, ?) ON CONFLICT (consumer, mid) DO NOTHING`,
		consumer, mid)
	if res.Error != nil {
		return false, fmt.Errorf("inbox: 登记 %s/%s: %w", consumer, mid, res.Error)
	}
	return res.RowsAffected == 1, nil
}
