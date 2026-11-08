package authn

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// NonceStore 记录时间窗内已使用的 nonce，用于防重放。实现必须可并发使用，且 Claim 是原子的。
type NonceStore interface {
	// Claim 原子地占用 key，ttl 后自动释放。首次占用返回 true；已被占用返回 false。
	Claim(ctx context.Context, key string, ttl time.Duration) (bool, error)
}

// DefaultNonceKeyPrefix 是 Valkey 中 nonce 键的默认前缀（apigw 的 Valkey ACL 需放行该前缀）。
const DefaultNonceKeyPrefix = "iot:nonce:"

// ValkeyNonceStore 是基于 Valkey 的 NonceStore：SET key 1 NX PX ttl。多副本 apigw 共享，跨实例防重放。
type ValkeyNonceStore struct {
	client redis.UniversalClient
	prefix string
}

var _ NonceStore = (*ValkeyNonceStore)(nil)

// NewValkeyNonceStore 创建 Valkey NonceStore；prefix 为空时使用 DefaultNonceKeyPrefix。
func NewValkeyNonceStore(client redis.UniversalClient, prefix string) (*ValkeyNonceStore, error) {
	if client == nil {
		return nil, errors.New("authn: Valkey 客户端不能为空")
	}
	if prefix == "" {
		prefix = DefaultNonceKeyPrefix
	}
	return &ValkeyNonceStore{client: client, prefix: prefix}, nil
}

// Claim 用 SET NX PX 原子占用 key。
func (s *ValkeyNonceStore) Claim(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if ttl < time.Millisecond {
		return false, errors.New("authn: nonce 的 ttl 不能小于 1ms")
	}
	ok, err := s.client.SetNX(ctx, s.prefix+key, 1, ttl).Result()
	if err != nil {
		return false, errorx.Unavailable(errorx.ReasonUnavailable, "防重放存储暂不可用").
			WithCause(fmt.Errorf("authn: Valkey SET NX: %w", err))
	}
	return ok, nil
}

// ErrNonceStoreFull 表示内存 NonceStore 已达容量上限（拒绝请求比放过可能的重放更安全）。
var ErrNonceStoreFull = errorx.ResourceExhausted(errorx.ReasonRateLimited, "请求过多，请稍后重试")

// MemoryNonceStore 是进程内的 NonceStore，用于单实例部署与测试。过期条目在 Claim 时按时钟惰性清理；
// 达到容量上限时拒绝新的 nonce（返回 ErrNonceStoreFull）。
type MemoryNonceStore struct {
	clk clock.Clock
	max int

	mu      sync.Mutex
	entries map[string]time.Time // 由 mu 保护：key → 过期时间
	expiry  expiryHeap           // 由 mu 保护：按过期时间排序的最小堆
}

var _ NonceStore = (*MemoryNonceStore)(nil)

// NewMemoryNonceStore 创建内存 NonceStore；maxEntries 为容量上限，必须为正数。
func NewMemoryNonceStore(clk clock.Clock, maxEntries int) (*MemoryNonceStore, error) {
	if clk == nil || maxEntries <= 0 {
		return nil, errors.New("authn: 内存 NonceStore 需要时钟与正数容量")
	}
	return &MemoryNonceStore{clk: clk, max: maxEntries, entries: make(map[string]time.Time)}, nil
}

// Claim 占用 key。
func (s *MemoryNonceStore) Claim(_ context.Context, key string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, errors.New("authn: nonce 的 ttl 必须为正数")
	}
	now := s.clk.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purge(now)
	if exp, ok := s.entries[key]; ok && now.Before(exp) {
		return false, nil
	}
	if len(s.entries) >= s.max {
		return false, ErrNonceStoreFull
	}
	exp := now.Add(ttl)
	s.entries[key] = exp
	heap.Push(&s.expiry, expiryItem{key: key, at: exp})
	return true, nil
}

// Len 返回当前记录的 nonce 数量（含尚未清理的过期条目）。
func (s *MemoryNonceStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// purge 清理已过期的条目；调用方需持有锁。
func (s *MemoryNonceStore) purge(now time.Time) {
	for s.expiry.Len() > 0 && !now.Before(s.expiry[0].at) {
		it, _ := heap.Pop(&s.expiry).(expiryItem)
		if exp, ok := s.entries[it.key]; ok && exp.Equal(it.at) {
			delete(s.entries, it.key)
		}
	}
}

type expiryItem struct {
	key string
	at  time.Time
}

// expiryHeap 是按过期时间排序的最小堆（container/heap）。
type expiryHeap []expiryItem

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h expiryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *expiryHeap) Push(x any) {
	it, _ := x.(expiryItem)
	*h = append(*h, it)
}

func (h *expiryHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}
