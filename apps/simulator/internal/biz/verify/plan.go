package verify

import (
	"errors"
	"math"
	"slices"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

// SampleTotals 对每个阶段、租户、产品和分组独立计数。落库数仅累计值正确、归属正确的首条记录。
type SampleTotals struct {
	Phase      string `json:"phase"`
	Tenant     string `json:"tenant_id"`
	Product    string `json:"product_id"`
	Group      string `json:"group"`
	Devices    int    `json:"devices"`
	Planned    int64  `json:"planned"`
	Sent       int64  `json:"sent"`
	Replied    int64  `json:"replied"`
	Properties int64  `json:"properties"`
	Mirror     int64  `json:"mirror"`
	MaxLagMS   int64  `json:"max_lag_ms"`
}

func (e *Engine) validatePlan(runs []ledger.Run) error {
	for i := range runs {
		run := &runs[i]
		if e.plan == nil {
			if run.Sampling != nil || run.Scenario == "p3-m1" || run.Scenario == "p3-m1-10k" {
				return errors.New("缺少统一的双属性采样计划")
			}
			continue
		}
		if !e.sameSampling(run) {
			return errors.New("分片间双属性采样计划不一致")
		}
		if run.Valid != nil && !run.ValidClock() {
			e.invalid = true
		}
		if run.Valid != nil && (!run.Checks["clock"] || !run.Checks["sampling"] || run.Samples == 0) {
			e.invalid = true
		}
	}
	if e.plan == nil {
		return nil
	}
	return e.validateSampleCounts(runs)
}

func (e *Engine) validateSampleCounts(runs []ledger.Run) error {
	if err := e.validatePeriods(); err != nil {
		return err
	}
	if err := e.validateMembers(); err != nil {
		return err
	}
	for i := range runs {
		if runs[i].Valid != nil && runs[i].Samples != e.expectedSamples(&runs[i]) {
			e.invalid = true
		}
	}
	return nil
}

func (e *Engine) validateMembers() error {
	count := 0
	for _, lane := range e.plan.Lanes {
		p := e.products[lane.ProductID]
		if p == nil || p.TenantID != lane.TenantID || !scenario.ValidName(lane.Group) ||
			lane.Count <= 0 || lane.Count > len(p.Devices) ||
			math.IsNaN(lane.Temperature) || math.IsInf(lane.Temperature, 0) {
			return errors.New("双属性分组归属或参数无效")
		}
		count += lane.Count
	}
	if count == 0 || count != len(e.devices) {
		return errors.New("分片未完整覆盖计划设备")
	}
	return e.validatePositions()
}

func (e *Engine) validatePositions() error {
	seen := map[scenario.SampleSlot]bool{}
	for _, p := range e.products {
		for _, slot := range p.Slots {
			if slot.Lane < 0 || slot.Lane >= len(e.plan.Lanes) || seen[slot] {
				return errors.New("双属性设备位置非法或重复")
			}
			lane := e.plan.Lanes[slot.Lane]
			if lane.ProductID != p.ProductID || slot.Index < 0 || slot.Index >= lane.Count {
				return errors.New("设备不属于指定的双属性分组")
			}
			seen[slot] = true
		}
	}
	return nil
}

func (e *Engine) validatePeriods() error {
	if len(e.plan.CyclesMS) != len(e.phases) || len(e.phases) == 0 ||
		e.phases[0].StartMS < e.span.Start+scenario.SampleLeadMS {
		return errors.New("双属性采样阶段缺失或早于建连起点")
	}
	start := e.phases[0].StartMS
	measured := false
	for i, p := range e.phases {
		cycle := e.plan.CyclesMS[i]
		if p.StartMS != start || p.EndMS <= start || (p.EndMS-start)%scenario.Tick.Milliseconds() != 0 ||
			!validCycle(cycle) ||
			p.Measure && (cycle == 0 || p.EndMS-start < cycle) {
			return errors.New("双属性采样阶段或周期非法")
		}
		measured = measured || p.Measure
		start = p.EndMS
	}
	if !measured || start != e.span.End {
		return errors.New("双属性采样阶段覆盖不完整")
	}
	return nil
}

func (e *Engine) totals(phase int) []SampleTotals {
	out := make([]SampleTotals, len(e.plan.Lanes))
	for j, lane := range e.plan.Lanes {
		out[j] = SampleTotals{
			Phase: e.phases[phase].Name, Tenant: lane.TenantID, Product: lane.ProductID,
			Group: lane.Group, Devices: lane.Count,
		}
	}
	return out
}

func validCycle(ms int64) bool {
	return ms == 0 || ms >= 100 && ms <= (24*time.Hour).Milliseconds() && ms%scenario.Tick.Milliseconds() == 0
}

// 每个分片保留第一条及每万条中的最后一条，独立从计划计算应有样本数。
func (e *Engine) expectedSamples(run *ledger.Run) int {
	var n int64
	for i, p := range e.phases {
		cycle := e.plan.CyclesMS[i]
		if cycle == 0 {
			continue
		}
		timing := e.plan.Timings(i)
		for j := range run.Products {
			for _, slot := range run.Products[j].Slots {
				remain := p.EndMS - p.StartMS - timing[slot.Lane].OffsetMS(slot.Index)
				if remain > 0 {
					n += 1 + (remain-1)/cycle
				}
			}
		}
	}
	return int(n/10000) + 1
}

func (e *Engine) sameSampling(run *ledger.Run) bool {
	p := run.Sampling
	return p != nil && p.Seed == e.plan.Seed && p.LeadMS == scenario.SampleLeadMS &&
		p.ThresholdMS == scenario.SampleThreshold.Milliseconds() && slices.Equal(run.Phases, e.phases) &&
		slices.Equal(p.CyclesMS, e.plan.CyclesMS) && slices.Equal(p.Lanes, e.plan.Lanes)
}
