package pipeline

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"
)

type scriptSecond struct {
	groupResult
	At         int64 `json:"start_ms"`
	FirstReply int64 `json:"first_success_replied_ms"`
}

// 保持 device-sdk §11.3 的精确台数和每台速率。load_scale 只调整 A，不把缺口重新分给 D。
func scriptRates(name, phase string) map[string]int {
	switch name {
	case scriptLoop:
		return map[string]int{"x": 20, "y": 20, "b": 20}
	case scriptAlloc:
		return map[string]int{"a": 20, "b": 20, "c": 20, "e": 150}
	case scriptDown:
		return map[string]int{"a": 20, "b": 20, "c": 20, "d": 100}
	case scriptSlow:
		return map[string]int{"a": 100, "b": 20, "d": 9000}
	case scriptMedium:
		a := 1000
		if phase == "cost5" {
			a = 500
		}
		return map[string]int{"a": a, "b": 20, "d": 9000}
	case scriptTenant:
		return map[string]int{"a": 1000, "d": 9000}
	}
	return nil
}

func (j *job) scriptRate(r report, p period) error {
	rates := scriptRates(j.l.Name, p.Name)
	if len(rates) == 0 {
		return nil
	}
	var total, a int64
	for group, target := range rates {
		g, err := r.group(p.Name, group)
		if err != nil {
			return err
		}
		if p.End <= p.Start {
			return invalid("%s 的计量区间为空", p.Name)
		}
		actual := 1000 * float64(g.Sent) / float64(p.End-p.Start)
		j.r.observe(p.Name+"."+group+"_sent_per_second", actual)
		if math.Abs(actual-float64(target)) > 0.01*float64(target) {
			return invalid("%s/%s 实际每秒发送 %.2f 条，目标 %d 条", p.Name, group, actual, target)
		}
		p99, err := g.latency()
		if err != nil {
			return err
		}
		if math.Abs(g.P99-p99) > 1e-6 {
			return invalid("%s/%s 的 P99 与时延分桶不符", p.Name, group)
		}
		if group == "a" {
			a = g.Sent
		}
		total += g.Sent
	}
	if a != 0 {
		j.r.observe(p.Name+".a_ratio", float64(a)/float64(total))
	}
	return nil
}

// 与模拟器 ledger.Histogram.Millis 一致。重聚合原始纳秒桶，不能对每秒的 P99 求平均。
func (g groupResult) latency() (float64, error) {
	var count int64
	keys := make([]int, 0, len(g.Reply))
	for k, v := range g.Reply {
		if k < -1 || v < 0 {
			return 0, invalid("%s/%s 的时延分桶无效", g.Phase, g.Group)
		}
		keys = append(keys, k)
		count += v
	}
	if count < g.OK || count == 0 || count > g.Sent {
		return 0, invalid("%s/%s 的时延样本数无效", g.Phase, g.Group)
	}
	slices.Sort(keys)
	left := int64(math.Ceil(.99 * float64(count)))
	for _, k := range keys {
		left -= g.Reply[k]
		if left <= 0 {
			if k < 0 {
				return 0, nil
			}
			return math.Pow(1.019, float64(k)) / float64(time.Millisecond), nil
		}
	}
	return 0, invalid("%s/%s 缺少 P99", g.Phase, g.Group)
}

// 只合并完整落入 [start, end) 的秒段，避免在注入和恢复分界混入另一侧的样本。
func (r report) section(p period, group string) (groupResult, error) {
	g := groupResult{Phase: p.Name, Group: group, Reply: make(map[int]int64)}
	var n int64
	var last int64
	for i := range r.Seconds {
		s := &r.Seconds[i]
		if s.Group != group || s.At < p.Start || s.At+1000 > p.End {
			continue
		}
		if n > 0 && s.At != last+1000 {
			return g, invalid("%s/%s 的秒段不连续", p.Name, group)
		}
		n++
		last = s.At
		g.Sent += s.Sent
		g.Expected += s.Expected
		g.OK += s.OK
		g.Code6801 += s.Code6801
		g.Code6802 += s.Code6802
		for k, v := range s.Reply {
			g.Reply[k] += v
		}
	}
	if g.Expected == 0 || n == 0 || (p.End-p.Start)-n*1000 >= 2000 {
		return g, invalid("%s/%s 的有效秒段不足", p.Name, group)
	}
	p99, err := g.latency()
	g.P99 = p99
	return g, err
}

func (j *job) controls(r report, p period, groups ...string) error {
	samples := report{Scenario: r.Scenario}
	for _, name := range groups {
		before, err := r.group("before", name)
		if err != nil {
			return err
		}
		group, err := r.section(p, name)
		if err != nil {
			return err
		}
		samples.Groups = append(samples.Groups, before, group)
		j.r.observe(p.Name+"."+name+"_p99_ms", group.P99)
	}
	return samples.unaffected(p.Name, groups...)
}

func allocPhases(parent period) []period {
	const d = int64(3 * time.Minute / time.Millisecond)
	return []period{
		{"native", parent.Start, parent.Start + d, true},
		{"regex", parent.Start + d, parent.Start + 2*d, true},
		{"alloc", parent.Start + 2*d, parent.Start + 3*d, true},
	}
}

func (j *job) faultSamples(ctx context.Context, r report, p period) error {
	phases := allocPhases(p)
	if p.End != phases[2].End {
		return invalid("三类失控脚本未各注入 3 分钟")
	}
	for _, phase := range phases {
		if err := j.controls(r, phase, "b", "c"); err != nil {
			return err
		}
		a, err := r.section(phase, "a")
		if err != nil {
			return err
		}
		if a.Code6801+a.Code6802 != a.Expected || a.OK > 0 {
			return failed("%s 失控脚本未全部返回 6801 或 6802", phase.Name)
		}
		// 同版本的上一次熔断可能覆盖后一项。必须在本段再次进入脚本执行，并观察到执行失败。
		if err := j.pressure(ctx, phase, "execution_failures", "iot_script_exec_failures_total", ""); err != nil {
			return err
		}
	}
	return nil
}

func (j *job) downSamples(ctx context.Context, r report, p period) error {
	start, end := j.r.Events["pool_stopped"], j.r.Events["pool_restore"]
	const duration = int64(10 * time.Minute / time.Millisecond)
	if start < p.Start || start >= p.End || end-start < duration || j.r.Events["pool_ready"] < end {
		return invalid("未观测到整池停机 10 分钟和恢复")
	}
	// Docker stop 有优雅停机时间。尾部秒段可能位于 recover 内，仍应计入停机样本。
	window := period{"pool_down", start, start + duration, true}
	return errors.Join(j.controls(r, window, "c", "d"),
		j.pressure(ctx, window, "retry", "iot_processor_script_retry_total", `,reason="platform"`))
}

func (j *job) pressure(ctx context.Context, p period, name, series, labels string) error {
	value, err := j.monitor.increase(ctx, p, series+`{pool="`+j.users["a"].Pool+`"`+labels+"}")
	if err != nil {
		return err
	}
	j.r.observe(p.Name+"."+name, value)
	if value <= 0 {
		return invalid("%s 的目标池未观察到 %s 增长", p.Name, series)
	}
	return nil
}

func (j *job) slowPressure(ctx context.Context, p period) error {
	pool := `{pool="` + j.users["a"].Pool + `"}`
	if err := j.unchanged(ctx, p, "iot_script_circuit_open_total"+pool); err != nil {
		return err
	}
	if p.Name == "slow" {
		return j.pressure(ctx, p, "overload_rejected", "iot_processor_script_overload_rejected_total", "")
	}
	return j.zero(ctx, p, `iot_mq_consumer_paused{consumer="processor-uplink"}`)
}
