package coverage

import (
	"time"

	"github.com/google/uuid"
)

// ReplayOrigin 同时标识第一条上行和实际隔离的投递。脚本及多次补偿不能把两者混用。
type ReplayOrigin struct {
	Epoch       uuid.UUID
	Partition   int
	Sequence    int64
	Stream      string
	Isolated    int64
	RequirePlan bool
}

// ReplayBoundary 是同代主库按只读列核实的计划位置和目标流身份。
type ReplayBoundary struct {
	GuardSeq, RetiredThrough, BlockSize int64
	PlanCreatedAt, StreamCreatedAt      time.Time
}

// ReplaySlot 是一次尝试唯一可能新增的物理位置，对应目标流 Expected-Last-Sequence+1。
type ReplaySlot struct {
	Origin ReplayOrigin
	Target int64
}
