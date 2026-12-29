package biz

import (
	"bytes"
	"time"
)

// Decision 决定单次变更的版本与副作用，不读写数据库。
type Decision struct {
	Outcome                       Outcome
	Version                       int64
	Write, NeedsQuota, Supplement bool
}

// Decide 按当前最高版本判断登记。已到期版本被更高版本替换时仍要补发原消息。
func Decide(current *Timer, spec Spec, now time.Time) Decision {
	return decideSchedule(current, spec, now, false)
}

// 只有经稳定意图判重的登记可以在同版替换时补投，旧接口保留原语义。
func decideSchedule(current *Timer, spec Spec, now time.Time, hasIntent bool) Decision {
	if current == nil {
		return Decision{Outcome: Created, Version: spec.Version, Write: true, NeedsQuota: true}
	}
	if current.Version > spec.Version || (current.Version == spec.Version && current.State != Pending) {
		return Decision{Outcome: Superseded, Version: current.Version}
	}
	if current.Version == spec.Version && current.FireAt.Equal(spec.FireAt.Truncate(time.Microsecond)) &&
		bytes.Equal(current.Payload, spec.Payload) {
		return Decision{Outcome: Unchanged, Version: current.Version}
	}
	matured := current.State == Pending && !current.FireAt.After(now)
	return Decision{
		Outcome: Replaced, Version: spec.Version, Write: true, NeedsQuota: current.State != Pending,
		Supplement: matured && (hasIntent || current.Version < spec.Version),
	}
}

// DecideCancel 将带版本上限的取消视为水位。即使还未登记也要拒绝以后迟到的旧版本。
func DecideCancel(current *Timer, ref Ref, now time.Time) Decision {
	if current == nil {
		if ref.MaxVersion != nil {
			return Decision{Outcome: NotFound, Version: *ref.MaxVersion, Write: true}
		}
		return Decision{Outcome: NotFound}
	}
	v := current.Version
	if ref.MaxVersion != nil {
		if current.State == Pending && *ref.MaxVersion < v {
			return Decision{Outcome: KeptNewer, Version: v}
		}
		v = max(v, *ref.MaxVersion)
	}
	if current.State != Pending {
		return Decision{Outcome: NotFound, Version: v, Write: v > current.Version}
	}
	return Decision{Outcome: CancelSucceeded, Version: v, Write: true, Supplement: !current.FireAt.After(now)}
}
