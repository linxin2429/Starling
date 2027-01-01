package biz

import "time"

// Decision 决定单次变更的版本与副作用，不读写数据库。
type Decision struct {
	Outcome                       Outcome
	Version                       int64
	Write, NeedsQuota, Supplement bool
}

// Decide 按当前最高版本判断登记。同一版本以首次登记的内容为准，到期后不再接受，不比较内容。
// 内容不同时也返回原登记的 ID，重试因此不会再分配新 ID。
// 更高版本替换已到期、尚未结束的定时器时，须补投原消息。
func Decide(current *Timer, spec Spec, now time.Time) Decision {
	if current == nil {
		return Decision{Outcome: Created, Version: spec.Version, Write: true, NeedsQuota: true}
	}
	if current.Version > spec.Version {
		return Decision{Outcome: Superseded, Version: current.Version}
	}
	if current.Version == spec.Version {
		if current.State == Pending && current.FireAt.After(now) {
			return Decision{Outcome: Unchanged, Version: current.Version}
		}
		return Decision{Outcome: Superseded, Version: current.Version}
	}
	return Decision{
		Outcome: Replaced, Version: spec.Version, Write: true, NeedsQuota: current.State != Pending,
		Supplement: current.State == Pending && !current.FireAt.After(now),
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
