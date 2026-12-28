package ingest

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// ModelPath 标识一次写入依据的产品、消息版本及物理列。Version 为零代表未携带版本的旧消息。
type ModelPath struct {
	ProductID uuid.UUID
	Version   int64
	Field     schema.SemanticPath
	Mirror    bool
}

// ModelLimits 只包含受限路径。零值表示冻结或不兼容，正时间为核准新语义允许写入的采样下界。
type ModelLimits map[ModelPath]time.Time

// ModelGuard 按租户批量检查主库冻结、语义摘要及历史切点。缺少路径或无法核实返回错误。
type ModelGuard interface {
	Limits(ctx context.Context, tenant uuid.UUID, paths []ModelPath) (ModelLimits, error)
}

type modelRef struct {
	index    int
	earliest time.Time
}

// 整个消费批只登记一次相同路径。按原消息下标反查涉及的全部属性，先核实再合并同毫秒行。
type modelChecks map[uuid.UUID]pathChecks

type pathChecks map[ModelPath][]modelRef

func (c modelChecks) add(index int, m *Message, dir schema.Directory, cutoff time.Time) {
	if c == nil {
		return
	}
	checks := c[m.TenantID]
	if checks == nil {
		checks = make(pathChecks)
		c[m.TenantID] = checks
	}
	for _, point := range m.Points {
		if point.Time.Before(cutoff) {
			continue
		}
		id := point.ID
		for field := range dir[id].Paths(id) {
			key := ModelPath{
				ProductID: m.ProductID, Version: m.Version, Field: field, Mirror: m.Source != nil && field.Numeric,
			}
			refs := checks[key]
			if len(refs) == 0 || refs[len(refs)-1].index != index {
				checks[key] = append(refs, modelRef{index: index, earliest: point.Time})
			} else if point.Time.Before(refs[len(refs)-1].earliest) {
				refs[len(refs)-1].earliest = point.Time
			}
		}
	}
}

// verify 前后两次使用相同的目录快照。依赖不可用时保留原消息重试，禁止按已写入确认。
// 核实和实际写入分开执行，避免持有数据库事务等待外部存储。
func (c modelChecks) verify(ctx context.Context, guard ModelGuard, results []Result) bool {
	failed := false
	for i, failure := range c.failures(ctx, guard) {
		r := &results[i]
		if r.Outcome == Skipped || r.Outcome == Written {
			r.Outcome, r.Err, r.RawFailed, r.MirrorFailed = failure.Outcome, failure.Err, true, r.Mirror
			failed = true
		}
	}
	return failed
}

func (c modelChecks) failures(ctx context.Context, guard ModelGuard) map[int]Result {
	var failures map[int]Result
	for tenant, checks := range c {
		paths := slices.Collect(maps.Keys(checks))
		limits, err := guard.Limits(ctx, tenant, paths)
		if err == nil && len(limits) == 0 {
			continue
		}
		if failures == nil {
			failures = make(map[int]Result)
		}
		checks.mark(failures, limits, err)
	}
	return failures
}

func (c pathChecks) mark(failures map[int]Result, limits ModelLimits, err error) {
	result := failure(ErrInvalid)
	if err != nil {
		result = failure(err)
	}
	for path, refs := range c {
		from, restricted := limits[path]
		if err == nil && !restricted {
			continue
		}
		for _, ref := range refs {
			if err != nil || from.IsZero() || ref.earliest.Before(from) {
				failures[ref.index] = result
			}
		}
	}
}

// 补列和拆批都可能跨过冻结时刻。若其中一条路径变化，整组重新规划，
// 防止直接提交已混合了旧字段的行。下一次消费会在合并前单独隔离不兼容项。
func (e *execution) canResubmit(ctx context.Context, b Batch) bool {
	if len(e.checks) == 0 || b.Target.Product == (schema.Key{}) && b.Target.Stable != schema.Extension {
		return true
	}
	bad := e.checks.failures(ctx, e.guard)
	for i := range b.Rows {
		for _, part := range b.Rows[i].Parts {
			if _, found := bad[part.Index]; found {
				return false
			}
		}
	}
	return true
}
