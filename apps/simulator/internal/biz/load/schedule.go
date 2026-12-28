package load

import (
	"math"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

// Slice 是压测时间片长度。
const Slice = scenario.Tick

// Schedule 按同组同调速规则聚合设备。时间片开销只与速率和调速规则数有关。
type Schedule struct {
	Plan    *scenario.Sampling
	Slots   []scenario.SampleSlot
	cuts    []int64
	buckets map[int64][]int
	phase   int
	lanes   []*lane
	devices []scheduled
	due     []int
}

type scheduled struct {
	lane    *lane
	enabled bool
}

type lane struct {
	members  []int
	scales   []*scenario.Action
	active   int
	position int
	rate     float64
	fraction float64
}

// NewSchedule 按全局顺序建表，成员为本分片内下标。其他分片的设备保留空位置，使切片与分片数无关。
func NewSchedule(sc *scenario.Scenario, shard scenario.Shard) *Schedule {
	s := &Schedule{}
	if sc.IsSampling() {
		s.Plan, s.Slots = sc.SamplePlan(shard)
		s.cuts = append(s.cuts, 0)
		for i, p := range sc.Phases {
			s.cuts = append(s.cuts, s.cuts[i]+p.Duration.Milliseconds())
		}
		return s
	}
	total := 0
	for i := range sc.Groups {
		g := &sc.Groups[i]
		total += g.Count * *g.Weight
	}
	for i := range sc.Groups {
		g := &sc.Groups[i]
		perDevice := float64(sc.Load.Rate) * float64(*g.Weight) / float64(total)
		var scales []*scenario.Action
		for i := range sc.Actions {
			a := &sc.Actions[i]
			if a.Type == "load_scale" && a.Select.Group == g.Name {
				scales = append(scales, a)
			}
		}
		s.group(shard, g.Count, perDevice, scales)
	}
	return s
}

func (s *Schedule) group(shard scenario.Shard, count int, rate float64, scales []*scenario.Action) {
	lanes := map[string]*lane{}
	mask := make([]byte, len(scales))
	for i := range count {
		for j, a := range scales {
			mask[j] = 0
			if a.Select.Rank(i) >= 0 {
				mask[j] = 1
			}
		}
		l := lanes[string(mask)]
		if l == nil {
			l = &lane{rate: rate}
			for j, a := range scales {
				if mask[j] == 1 {
					l.scales = append(l.scales, a)
				}
			}
			s.lanes = append(s.lanes, l)
			lanes[string(mask)] = l
		}
		index := -1
		if i%shard.Count == shard.Index {
			index = len(s.devices)
			s.devices = append(s.devices, scheduled{lane: l, enabled: true})
			l.active++
		}
		l.members = append(l.members, index)
	}
}

// Enable 让暂停、永久离线或 skip 策略下离线的设备同时退出负载目标和实际调度。
func (s *Schedule) Enable(index int, enabled bool) {
	if s.Plan != nil {
		// 离线设备保留原时间片，少发将导致台账不完整。
		return
	}
	d := &s.devices[index]
	if d.enabled == enabled {
		return
	}
	d.enabled = enabled
	if enabled {
		d.lane.active++
	} else {
		d.lane.active--
	}
}

// Step 返回当前时间片轮到的分片内设备下标和应产生的条数。返回切片仅在下次调用前有效。
func (s *Schedule) Step(offset, duration time.Duration, ratio float64) ([]int, float64) {
	if s.Plan != nil {
		due := s.samples(offset.Milliseconds())
		return due, float64(len(due))
	}
	var target float64
	s.due = s.due[:0]
	for _, l := range s.lanes {
		perDevice := duration.Seconds() * ratio * l.rate
		for _, a := range l.scales {
			if offset >= a.Offset && offset < a.Offset+a.Duration {
				perDevice *= *a.Factor
			}
		}
		target += perDevice * float64(l.active)
		l.fraction += perDevice * float64(len(l.members))
		n := int(math.Floor(l.fraction + 1e-9))
		l.fraction -= float64(n)
		for range n {
			index := l.members[l.position]
			l.position = (l.position + 1) % len(l.members)
			if index >= 0 && s.devices[index].enabled {
				s.due = append(s.due, index)
			}
		}
	}
	return s.due, target
}

func (s *Schedule) samples(ms int64) []int {
	if ms >= s.cuts[len(s.cuts)-1] {
		return nil
	}
	for ms >= s.cuts[s.phase+1] {
		s.phase++
		s.buckets = nil
	}
	cycle := s.Plan.CyclesMS[s.phase]
	if cycle == 0 {
		return nil
	}
	if s.buckets == nil {
		s.buckets = make(map[int64][]int)
		timings := s.Plan.Timings(s.phase)
		for i, slot := range s.Slots {
			offset := timings[slot.Lane].OffsetMS(slot.Index)
			s.buckets[offset] = append(s.buckets[offset], i)
		}
	}
	return s.buckets[(ms-s.cuts[s.phase])%cycle]
}
