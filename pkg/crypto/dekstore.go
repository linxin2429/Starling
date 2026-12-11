package crypto

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"
)

var (
	// ErrDEKNotFound 表示租户（或指定版本）的数据密钥不存在。
	ErrDEKNotFound = errors.New("crypto: 数据密钥不存在")
	// ErrDEKExists 表示同一租户的同一 DEK 版本已存在（并发创建或轮换时的冲突）。
	ErrDEKExists = errors.New("crypto: 数据密钥版本已存在")
)

// WrappedDEK 是被 KEK 加密后的租户数据密钥，由使用它的服务保存在自己的库中（SEC-21）。
type WrappedDEK struct {
	// TenantID 为所属租户。
	TenantID string
	// Version 为租户内的 DEK 版本号，从 1 开始递增，写入字段密文头并保存为 key_version 列。
	Version uint32
	// Wrapped 为 KMS 加密后的数据密钥。
	Wrapped []byte
	// KEKVersion 为加密 Wrapped 时使用的 KEK 版本号，KEK 轮换后据此找出需要 Rewrap 的记录。
	KEKVersion uint32
	// CreatedAt 为创建时间（UTC）。
	CreatedAt time.Time
}

func (d *WrappedDEK) clone() *WrappedDEK {
	c := *d
	c.Wrapped = slices.Clone(d.Wrapped)
	return &c
}

// DEKStore 保存租户的 wrapped 数据密钥。各服务在 data 层用自己的数据库实现（PostgreSQL 使用 pkg/dekstore），
// 实现必须可并发使用，且所有查询都按 tenant_id 过滤。
type DEKStore interface {
	// Current 返回租户版本号最大的 DEK；不存在时返回 ErrDEKNotFound。
	Current(ctx context.Context, tenantID string) (*WrappedDEK, error)
	// Get 返回租户指定版本的 DEK；不存在时返回 ErrDEKNotFound。
	Get(ctx context.Context, tenantID string, version uint32) (*WrappedDEK, error)
	// Create 写入新的 DEK 版本；同一租户同一版本已存在时返回 ErrDEKExists（依赖唯一约束实现乐观并发）。
	Create(ctx context.Context, dek *WrappedDEK) error
	// UpdateWrapped 在 KEK 轮换后替换指定 DEK 的 wrapped 值与 KEK 版本；不存在时返回 ErrDEKNotFound。
	UpdateWrapped(ctx context.Context, tenantID string, version uint32, wrapped []byte, kekVersion uint32) error
	// ListStale 返回 KEK 版本低于 kekVersion 的 DEK（跨租户的平台级维护操作），最多 limit 条。
	ListStale(ctx context.Context, kekVersion uint32, limit int) ([]*WrappedDEK, error)
}

// MemoryDEKStore 是 DEKStore 的内存实现，用于测试与本地工具；数据不持久化。
type MemoryDEKStore struct {
	mu   sync.Mutex
	deks map[string]map[uint32]*WrappedDEK // 由 mu 保护：租户 → 版本 → DEK
}

var _ DEKStore = (*MemoryDEKStore)(nil)

// NewMemoryDEKStore 创建内存 DEKStore。
func NewMemoryDEKStore() *MemoryDEKStore {
	return &MemoryDEKStore{deks: make(map[string]map[uint32]*WrappedDEK)}
}

// Current 返回租户版本号最大的 DEK。
func (m *MemoryDEKStore) Current(_ context.Context, tenantID string) (*WrappedDEK, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	vs := m.deks[tenantID]
	if len(vs) == 0 {
		return nil, ErrDEKNotFound
	}
	return vs[slices.Max(slices.Collect(maps.Keys(vs)))].clone(), nil
}

// Get 返回租户指定版本的 DEK。
func (m *MemoryDEKStore) Get(_ context.Context, tenantID string, version uint32) (*WrappedDEK, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.deks[tenantID][version]
	if !ok {
		return nil, ErrDEKNotFound
	}
	return d.clone(), nil
}

// Create 写入新的 DEK 版本。
func (m *MemoryDEKStore) Create(_ context.Context, dek *WrappedDEK) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	vs, ok := m.deks[dek.TenantID]
	if !ok {
		vs = make(map[uint32]*WrappedDEK)
		m.deks[dek.TenantID] = vs
	}
	if _, dup := vs[dek.Version]; dup {
		return ErrDEKExists
	}
	vs[dek.Version] = dek.clone()
	return nil
}

// UpdateWrapped 替换 wrapped 值与 KEK 版本。
func (m *MemoryDEKStore) UpdateWrapped(_ context.Context, tenantID string, version uint32, wrapped []byte,
	kekVersion uint32,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.deks[tenantID][version]
	if !ok {
		return ErrDEKNotFound
	}
	d.Wrapped = slices.Clone(wrapped)
	d.KEKVersion = kekVersion
	return nil
}

// ListStale 返回 KEK 版本低于 kekVersion 的 DEK，按租户与版本排序，最多 limit 条。
func (m *MemoryDEKStore) ListStale(_ context.Context, kekVersion uint32, limit int) ([]*WrappedDEK, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*WrappedDEK
	for _, vs := range m.deks {
		for _, d := range vs {
			if d.KEKVersion < kekVersion {
				out = append(out, d.clone())
			}
		}
	}
	slices.SortFunc(out, func(a, b *WrappedDEK) int {
		return cmp.Or(cmp.Compare(a.TenantID, b.TenantID), cmp.Compare(a.Version, b.Version))
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
