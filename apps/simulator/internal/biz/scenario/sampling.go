package scenario

import (
	"math"
	"math/rand/v2"
	"slices"
	"time"
)

const (
	// Tick 是设备调度和采样错相使用的最小时间片。
	Tick = 10 * time.Millisecond
	// SampleLeadMS 为双属性采样比计划发送提前的毫秒数。
	SampleLeadMS = int64(100)
	// SampleThreshold 是新建双属性产品的迟到阈值。
	SampleThreshold = time.Minute
	// ClockToleranceMS 限制接入节点与模拟器的时钟偏差。
	ClockToleranceMS = int64(10)
)

// Sampling 描述分片共同使用的独立发送计划。周期为零表示仅排空。
type Sampling struct {
	LeadMS      int64        `json:"lead_ms"`
	ThresholdMS int64        `json:"late_threshold_ms"`
	Seed        uint64       `json:"seed"`
	CyclesMS    []int64      `json:"cycles_ms"`
	Lanes       []SampleLane `json:"lanes"`
}

// SampleLane 是某租户内一个产品的分组。同产品可有多个互斥分组。
type SampleLane struct {
	Key         Key     `json:"-"`
	Group       string  `json:"group"`
	TenantID    string  `json:"tenant_id"`
	ProductID   string  `json:"product_id"`
	Count       int     `json:"count"`
	Temperature float64 `json:"temperature"`
}

// SampleSlot 对应清单中同位置的设备，Index 按分片前的租户分组确定。
type SampleSlot struct {
	Lane  int `json:"lane"`
	Index int `json:"index"`
}

// IsSampling 判断场景是否启用逐设备双属性校验。
func (s *Scenario) IsSampling() bool {
	return len(s.Groups) > 0 && s.Groups[0].Profile == "json2"
}

func (s *Scenario) validateSampling(p *problems) {
	if !s.IsSampling() {
		p.check(s.Load.SampleInterval == 0, "sample_interval 仅适用于 json2")
		for i := range s.Groups {
			g := &s.Groups[i]
			p.check(g.Profile != "json2" && g.TenantCounts == nil && g.Temperature == nil, "%s 不得与双属性分组混用", g.Name)
		}
		return
	}
	p.check(len(s.Actions) == 0 && s.Downlink.Rate == 0 && s.Load.ExtRatio == 0 && s.Load.Offline == "buffer" &&
		!s.ExpectServerDisconnect, "双属性场景不允许调速、断连、跳过、扩展列和下行")
	s.validateSampleGroups(p)
	s.validateCadence(p)
}

func (s *Scenario) validateCadence(p *problems) {
	if s.Load.SampleInterval == 0 {
		s.Load.SampleInterval = 10 * time.Second
	}
	interval := s.Load.SampleInterval
	p.check(interval >= 100*time.Millisecond && interval <= 24*time.Hour && interval%Tick == 0,
		"sample_interval 应在 100ms～24h 且对齐 10ms")
	p.check(s.Load.Rate == 0 || int64(s.Load.Rate)*interval.Milliseconds() == int64(s.Count())*1000,
		"load.rate 与设备数和采样间隔不符")
	measured := false
	for _, phase := range s.Phases {
		cycle := cycleMS(interval, *phase.LoadRatio)
		p.check(phase.Duration%Tick == 0 && (cycle > 0 || *phase.LoadRatio == 0),
			"%s 的时长和实际周期须对齐 10ms，周期不得超过 24h", phase.Name)
		if phase.Measure {
			measured = true
			p.check(cycle > 0 && phase.Duration.Milliseconds() >= cycle, "%s 的测量阶段至少包含一个完整周期", phase.Name)
		}
	}
	p.check(measured, "双属性场景缺少测量阶段")
}

func cycleMS(d time.Duration, ratio float64) int64 {
	if ratio <= 0 {
		return 0
	}
	ticks := float64(d) / float64(Tick) / ratio
	if ticks > float64(24*time.Hour/Tick) || math.Abs(ticks-math.Round(ticks)) > 1e-6 {
		return 0
	}
	return int64(math.Round(ticks)) * Tick.Milliseconds()
}

// SamplePlan 从配置和全局编号推导分片前的计划，不使用实发数据。
func (s *Scenario) SamplePlan(shard Shard) (*Sampling, []SampleSlot) {
	if !s.IsSampling() {
		return nil, nil
	}
	plan := &Sampling{Seed: *s.Seed, LeadMS: SampleLeadMS, ThresholdMS: SampleThreshold.Milliseconds()}
	for _, phase := range s.Phases {
		plan.CyclesMS = append(plan.CyclesMS, cycleMS(s.Load.SampleInterval, *phase.LoadRatio))
	}
	var slots []SampleSlot
	group, base := 0, 0
	for i, d := range s.segments() {
		if group != i {
			group, base = i, 0
		}
		g := &s.Groups[i]
		lane := len(plan.Lanes)
		plan.Lanes = append(plan.Lanes, SampleLane{
			Key: d.Key, Group: g.Name, Count: d.Count, Temperature: *g.Temperature,
		})
		first := (shard.Index - base%shard.Count + shard.Count) % shard.Count
		for j := first; j < d.Count; j += shard.Count {
			slots = append(slots, SampleSlot{Lane: lane, Index: j})
		}
		base += d.Count
	}
	return plan, slots
}

// Timing 保存一个租户分组在当前阶段的等距排列和整体相位。
type Timing struct {
	order         Select
	ticks, jitter int64
}

// Timings 先按种子排列设备，再把每个租户分组的时间片独立平移，避免小组在周期起点扎堆。
func (s *Sampling) Timings(phase int) []Timing {
	out := make([]Timing, len(s.Lanes))
	ticks := s.CyclesMS[phase] / Tick.Milliseconds()
	if ticks <= 0 {
		return out
	}
	for i, lane := range s.Lanes {
		t := &out[i]
		t.order = Select{Group: lane.Group, Ratio: new(1.0)}
		t.order.prepare(s.Seed^uint64(i), lane.Count)
		t.ticks = ticks
		t.jitter = rand.New(rand.NewPCG(s.Seed, uint64(i))).Int64N(ticks) //nolint:gosec // G404：仅用于固定种子错相
	}
	return out
}

// OffsetMS 返回当前设备在一个周期内的计划偏移（毫秒）。
func (t Timing) OffsetMS(index int) int64 {
	if t.ticks == 0 {
		return 0
	}
	return (int64(t.order.Rank(index))*t.ticks + t.jitter) / int64(t.order.count) * Tick.Milliseconds()
}

func (s *Scenario) validateSampleGroups(p *problems) {
	for i := range s.Groups {
		g := &s.Groups[i]
		p.check(g.Profile == "json2" && g.MQTT == "5" && *g.Weight == 1 && g.Lost.StayOfflineRatio == 0 &&
			*g.Mix == (Mix{Property: 100}), "%s 需要 MQTT 5、固定速率和纯属性上报", g.Name)
		if g.Temperature == nil {
			g.Temperature = new(20.0)
		}
		p.check(!math.IsNaN(*g.Temperature) && !math.IsInf(*g.Temperature, 0), "%s.temperature 非法", g.Name)
		if g.TenantCounts == nil {
			continue
		}
		total := 0
		for alias, n := range g.TenantCounts {
			p.check(slices.Contains(s.Tenants, alias) && n >= 0 && n <= maxScale, "%s.tenant_counts 的租户或数量无效", g.Name)
			total += n
		}
		p.check(g.Tenant == "" && total == g.Count, "%s.tenant_counts 须合计为 count 且不与 tenant 并用", g.Name)
	}
}
