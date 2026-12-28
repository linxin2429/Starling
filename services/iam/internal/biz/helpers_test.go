package biz_test

import (
	"context"
	"sync"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// fakeTx 直接执行 fn，并记录调用方式（单测不需要真实事务）。
type fakeTx struct {
	mu        sync.Mutex
	tenants   []uuid.UUID
	snapshots int
}

func (t *fakeTx) InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error {
	t.mu.Lock()
	t.tenants = append(t.tenants, tenantID)
	t.mu.Unlock()
	return fn(ctx)
}

func (t *fakeTx) InSnapshot(ctx context.Context, _ uuid.UUID, fn func(ctx context.Context) error) error {
	t.mu.Lock()
	t.snapshots++
	t.mu.Unlock()
	return fn(ctx)
}

// recordingEvents 记录发布的事件。
type recordingEvents struct {
	events []biz.Event
	err    error
}

func (r *recordingEvents) Publish(_ context.Context, events ...biz.Event) error {
	if r.err != nil {
		return r.err
	}
	r.events = append(r.events, events...)
	return nil
}

// recordingAuditor 记录审计；与真实实现一样，ctx 已取消时写入失败。
type recordingAuditor struct {
	entries  []biz.AuditEntry
	epochs   []biz.AuditEntry
	err      error
	epochErr error
}

func (r *recordingAuditor) Record(ctx context.Context, entries ...biz.AuditEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(entries) > 0 && entries[0].Entity == "grant_epoch" {
		if r.epochErr != nil {
			return r.epochErr
		}
	} else if r.err != nil {
		return r.err
	}
	for i := range entries {
		if entries[i].Entity == "grant_epoch" {
			r.epochs = append(r.epochs, entries[i])
		} else {
			r.entries = append(r.entries, entries[i])
		}
	}
	return nil
}

// countingMetrics 记录指标调用。
type countingMetrics struct {
	bumps   []string
	revoked map[string]int
	synced  map[string]int
}

func newCountingMetrics() *countingMetrics {
	return &countingMetrics{revoked: map[string]int{}, synced: map[string]int{}}
}

func (m *countingMetrics) VersionBumped(version, reason string) {
	m.bumps = append(m.bumps, version+"/"+reason)
}
func (m *countingMetrics) SessionsRevoked(reason string, n int) { m.revoked[reason] += n }
func (m *countingMetrics) CatalogSynced(result string)          { m.synced[result]++ }

// seqIDs 返回按序递增的 UUID。
type seqIDs struct{ n byte }

func (s *seqIDs) New() uuid.UUID {
	s.n++
	return uuid.UUID{15: s.n, 6: 0x70, 8: 0x80}
}

// epochAdvanced 模拟仓储成功递增单行代次。负责人的联动更新由事务集成测试核对。
func epochAdvanced(_ context.Context, _ uuid.UUID, kind biz.EpochKind, id uuid.UUID) ([]biz.EpochStep, error) {
	if kind == biz.EpochOwner {
		kind = biz.EpochUser
	}
	return []biz.EpochStep{{Kind: kind, ID: id, After: 2}}, nil
}
