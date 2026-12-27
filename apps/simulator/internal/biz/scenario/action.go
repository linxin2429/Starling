package scenario

import (
	"cmp"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"slices"
	"time"
)

type span struct{ start, duration time.Duration }

func (s *Scenario) validatePhases(p *problems) map[string]span {
	out := map[string]span{}
	p.check(len(s.Phases) > 0, "phases 不能为空")
	var start time.Duration
	for i := range s.Phases {
		phase := &s.Phases[i]
		if phase.LoadRatio == nil {
			phase.LoadRatio = new(1.0)
		}
		_, found := out[phase.Name]
		p.check((ValidName(phase.Name) || ValidAlias(phase.Name)) && !found, "phases[%d].name 非法或重复", i)
		p.check(ratio(*phase.LoadRatio), "phases[%d].load_ratio 须在 0～1", i)
		p.check(phase.Duration >= time.Millisecond && phase.Duration%time.Millisecond == 0,
			"phases[%d].duration 须为正毫秒数", i)
		p.check(phase.Duration <= math.MaxInt64-start, "phases[%d] 超出时间范围", i)
		out[phase.Name] = span{start, phase.Duration}
		start += phase.Duration
	}
	return out
}

func (s *Scenario) validateActions(p *problems, groups map[string]*Group, phases map[string]span) {
	previous := map[string][]*Action{}
	for i := range s.Actions {
		a := &s.Actions[i]
		group := groups[a.Select.Group]
		p.check(group != nil, "actions[%d].select.group 未登记", i)
		if a.Select.Ratio == nil {
			a.Select.Ratio = new(1.0)
		}
		valid := ratio(*a.Select.Ratio)
		p.check(valid, "actions[%d].select.ratio 须在 0～1", i)
		a.validateTime(p, phases)
		if !valid || group == nil || group.Count <= 0 || group.Count > maxScale || s.Seed == nil {
			continue
		}
		a.Select.prepare(*s.Seed, group.Count)
		switch a.Type {
		case "disconnect":
			a.validateDisconnect(p, previous[group.Name])
			previous[group.Name] = append(previous[group.Name], a)
		case "resend":
			p.check(group.Profile != "raw4", "resend 只能用于 JSON 分组")
		case "load_scale":
			p.check(a.Factor != nil && *a.Factor >= 0 && *a.Factor <= 10, "load_scale 需要 0～10 的 factor")
		case "raw_fault":
			p.check(group.Profile == "raw4", "raw_fault 只能用于 raw4")
			a.validateFault(p)
		default:
			p.check(false, "actions[%d].type 非法", i)
		}
	}
}

func (a *Action) validateTime(p *problems, phases map[string]span) {
	name, offset, err := splitAt(a.At)
	ph, ok := phases[name]
	p.check(ok && err == nil && offset >= 0 && offset < ph.duration, "动作 %q 未指定有效阶段与偏移", a.At)
	a.Offset = ph.start + offset
	length := a.Duration
	if a.Type == "disconnect" {
		length = a.Over
		p.check(length >= 0, "断开动作的 over 不能为负")
	} else {
		p.check(length > 0, "动作 %q 的 duration 须为正数", a.At)
	}
	p.check(length <= ph.duration-offset, "动作 %q 越过阶段", a.At)
}

func (a *Action) validateFault(p *problems) {
	p.check(slices.Contains([]string{"loop", "alloc", "busy", "native", "regex"}, a.Fault), "raw_fault 的 fault 非法")
	p.check(a.Probability != nil && ratio(*a.Probability), "raw_fault 的 probability 须在 0～1")
	if a.Fault != "busy" {
		p.check(a.DecodeCost == 0 && a.EncodeCost == 0 && a.FrameBytes == 0, "只有 busy 接受耗时与帧大小")
		return
	}
	a.DecodeCost = cmp.Or(a.DecodeCost, 40*time.Millisecond)
	valid := func(d time.Duration) bool { return d >= 100*time.Microsecond && d <= 45*time.Millisecond }
	p.check(valid(a.DecodeCost), "decode_cost 须为 100us～45ms")
	p.check(a.EncodeCost == 0 || valid(a.EncodeCost), "encode_cost 须为 0 或 100us～45ms")
	// 常规完整内容至少包含头、12 字符 id、类别及循环次数、seq、掩码和三个浮点数。
	p.check(a.FrameBytes == 0 || a.FrameBytes >= 62 && a.FrameBytes <= 204800, "frame_bytes 超出有效范围")
}

func (a *Action) validateDisconnect(p *problems, previous []*Action) {
	p.check(slices.Contains([]string{"graceful", "reset", "mute"}, a.Mode), "disconnect 的 mode 非法")
	p.check(a.Hold != nil && a.Hold.Min >= 0 && a.Hold.Max >= a.Hold.Min, "disconnect 的 hold 非法")
	for _, other := range previous {
		p.check(!tooClose(a, other), "分组 %s 中同一设备两次断开间隔不足 120 秒", a.Select.Group)
	}
}

// 同组选择共享同一排列，重叠部分是两者选中数较小的前缀。按排名求两条线之间的最短间隔，
// 不遍历数百万台设备，也不会把没有选中的设备误算在内。
func tooClose(a, b *Action) bool {
	n := min(a.Select.selected, b.Select.selected)
	if n == 0 {
		return false
	}
	if b.Offset < a.Offset {
		a, b = b, a
	}
	const gap = 120 * time.Second
	if b.Offset-a.Offset < gap {
		return true
	}
	if b.offsetFor(n-1)-a.offsetFor(n-1) >= gap {
		return false
	}
	// 间隔变小的方向可能跨过零，检查最接近零的两侧。
	l, r := 0, n
	for l < r {
		m := l + (r-l)/2
		if b.offsetFor(m)-a.offsetFor(m) >= gap {
			l = m + 1
		} else {
			r = m
		}
	}
	return l < n && b.offsetFor(l)-a.offsetFor(l) > -gap
}

func (s *Select) prepare(seed uint64, count int) {
	s.count = count
	s.selected = int(math.Round(*s.Ratio * float64(count)))
	h := fnv.New64a()
	_, _ = h.Write([]byte(s.Group))
	r := rand.New(rand.NewPCG(seed, h.Sum64())) //nolint:gosec // G404：可复现分组的排列
	s.first = r.IntN(count)
	s.stride = 1 + r.IntN(count)
	for gcd(s.stride, count) != 1 {
		s.stride = s.stride%count + 1
	}
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// Rank 返回选中的组内下标对应的排名，未选中返回 -1。
func (s Select) Rank(index int) int {
	if index < 0 || index >= s.count {
		return -1
	}
	rank := (s.first + index*s.stride) % s.count
	if rank >= s.selected {
		return -1
	}
	return rank
}

func (a *Action) offsetFor(rank int) time.Duration {
	// 先拆成整数和余数，避免较长的 over 与设备数相乘溢出。
	n, i := time.Duration(a.Select.selected), time.Duration(rank)
	return a.Offset + a.Over/n*i + (a.Over%n)*i/n
}

// AtDevice 返回设备动作时刻（相对首阶段），负数表示不在动作范围内。
func (a *Action) AtDevice(index int) time.Duration {
	rank := a.Select.Rank(index)
	if rank < 0 {
		return -1
	}
	return a.offsetFor(rank)
}
