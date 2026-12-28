package scriptclient

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

const (
	openAfter  = 3
	firstProbe = 5 * time.Minute
	lastProbe  = time.Hour
	clientOpen = "client_circuit_open"
)

// circuits 按租户、产品和版本单独隔离故障，所有疑似键共用一个单条串行通道。
// 只保存活跃或已发生过中断的版本，正常批全部完成后立即移除。
type circuits struct {
	clock   clock.Clock
	logger  *slog.Logger
	metrics *signals
	serial  chan struct{}

	mu   sync.Mutex
	keys map[ScriptRef]*circuit
}

type mode uint8

const (
	normal mode = iota
	suspect
	opened
	probing
	manual
)

type circuit struct {
	mode          mode
	active        int
	interruptions int
	delay         time.Duration
	next          time.Time
}

// admission 持有本次调用开始时的版本状态指针。人工操作会将其移除或替换，
// 此后才返回的旧调用不得覆盖新的状态。
type admission struct {
	state    *circuit
	isolated bool
}

func (k *circuit) blocked(now time.Time) bool {
	return k != nil && (k.mode == manual || k.mode == probing || (k.mode == opened && now.Before(k.next)))
}

func (s *circuits) blocked(ref ScriptRef) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keys[ref].blocked(s.clock.Now())
}

// begin 在实际发出前再次判定，防止排队期间产品被熔断。state 为空表示拒绝调用，
// isolated 为 true 时须先取得全局串行名额再复核。
func (s *circuits) begin(ref ScriptRef, locked bool) admission {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := s.keys[ref]
	if k.blocked(s.clock.Now()) {
		return admission{}
	}
	if k == nil {
		k = &circuit{}
		s.keys[ref] = k
	}
	if k.mode != normal && !locked {
		return admission{isolated: true}
	}
	if k.mode == opened {
		k.mode = probing
	}
	k.active++
	return admission{state: k, isolated: k.mode != normal}
}

func (s *circuits) finish(ctx context.Context, pool string, ref ScriptRef, a admission, outcome outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := a.state
	if s.keys[ref] != k {
		return
	}
	k.active--
	switch {
	case outcome == interrupted && !a.isolated && k.mode == normal:
		// 普通批也可能受同池其他脚本影响，仅首次标为疑似，不能计入隔离调用的连续中断。
		k.mode = suspect
		s.metrics.suspect.WithLabelValues(pool).Inc()
		s.logFor(pool, ref).WarnContext(ctx, "脚本批在途中断，标为疑似")
	case outcome == interrupted && a.isolated:
		k.interruptions++
		if k.interruptions >= openAfter {
			k.mode = opened
			k.delay = min(lastProbe, max(firstProbe, k.delay*2))
			k.next = s.clock.Now().Add(k.delay)
			s.metrics.keyOpen.WithLabelValues(pool).Inc()
			s.logFor(pool, ref).WarnContext(ctx, "脚本版本熔断打开")
		}
	case outcome == completed && a.isolated:
		delete(s.keys, ref)
		s.logFor(pool, ref).InfoContext(ctx, "脚本版本隔离解除")
	case a.isolated && k.mode == probing:
		// 配额或平台故障不能用来判定该脚本版本是否恢复，归还探测名额。
		k.mode = opened
	case k.mode == normal && k.active == 0:
		delete(s.keys, ref)
	}
}

// OpenCircuit 手动打开本进程上的指定脚本熔断，不触发半开探测，直到显式重置。
func (c *Client) OpenCircuit(tenantID, productID uuid.UUID, version int64) {
	ref := ScriptRef{TenantID: tenantID, ProductID: productID, Version: version}
	s := &c.scripts
	s.mu.Lock()
	defer s.mu.Unlock()
	if k := s.keys[ref]; k != nil && k.mode == manual {
		return
	}
	s.keys[ref] = &circuit{mode: manual}
	name := c.Pool(tenantID)
	s.metrics.keyOpen.WithLabelValues(name).Inc()
	s.logFor(name, ref).Warn("脚本版本熔断手动打开")
}

// ResetCircuit 清除本进程上指定脚本的熔断、疑似标记与中断计数。
func (c *Client) ResetCircuit(tenantID, productID uuid.UUID, version int64) {
	ref := ScriptRef{TenantID: tenantID, ProductID: productID, Version: version}
	s := &c.scripts
	s.mu.Lock()
	defer s.mu.Unlock()
	if k := s.keys[ref]; k != nil {
		delete(s.keys, ref)
		if k.mode != normal {
			s.logFor(c.Pool(tenantID), ref).Info("脚本版本熔断手动重置")
		}
	}
}

func (s *circuits) logFor(name string, ref ScriptRef) *slog.Logger {
	if ref.rule.RuleID != uuid.Nil {
		return s.logger.With("tenant_id", ref.TenantID.String(), "rule_id", ref.rule.RuleID.String(),
			"version_id", ref.rule.VersionID.String(), "node_id", ref.rule.NodeID, "pool", name)
	}
	return s.logger.With("tenant_id", ref.TenantID.String(), "product_id", ref.ProductID.String(),
		"script_version", ref.Version, "pool", name)
}
