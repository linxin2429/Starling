package query

import (
	"context"

	"github.com/google/uuid"
)

// Workload 区分共享同一时序查询连接池的工作类型。
type Workload uint8

// Interactive 之外的四类工作还需共用每副本 12 条的后台预算。
const (
	Interactive Workload = iota
	RuleAggregate
	Export
	Rollup
	ArchiveCheck
)

type workKey struct {
	tenant uuid.UUID
	class  Workload
}

type workloadKey struct{}

// WithWorkload 让后台复用普通查询用例时也受专用名额约束。
func WithWorkload(ctx context.Context, w Workload) context.Context {
	return context.WithValue(ctx, workloadKey{}, w)
}

// WorkloadFrom 返回当前工作类别，未指定为交互请求。
func WorkloadFrom(ctx context.Context) Workload {
	w, _ := ctx.Value(workloadKey{}).(Workload)
	return w
}

func (w Workload) limit() int {
	if w == RuleAggregate {
		return 2
	}
	return 1
}

// adjust 在总名额的同一把锁内增减后台名额。驱动超时仍占用原名额。
func (e *Executor) adjust(key workKey, n int) {
	if key.class == Interactive {
		return
	}
	e.background += n
	if key.class == ArchiveCheck {
		e.checks += n
	}
	e.classes[key] += n
	if e.classes[key] == 0 {
		delete(e.classes, key)
	}
}
