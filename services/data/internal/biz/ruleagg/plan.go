package ruleagg

import (
	"bytes"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// Plan 只含物理计数和游标，二维数组依次按路由顺序及设备顺序排列。
// Groups 是每个设备组的半开右边界。当前组完成时所有库的游标一起清零。
type Plan struct {
	Counts, Left [][]int64
	Cursors      []query.Cursor
	Groups       []int
	Group        int
	Part         int64
	Large        bool
}

// NewPlan 按设备顺序切分。单设备超过一组预算时独占一组，仍按复合键分片。
func NewPlan(counts [][]int64, devices int) (Plan, error) {
	if len(counts) == 0 || devices < 1 || devices > 100 {
		return Plan{}, biz.ErrCoverageIncomplete
	}
	p := Plan{Counts: counts, Left: make([][]int64, len(counts)), Cursors: make([]query.Cursor, len(counts))}
	sums := make([]int64, devices)
	var total int64
	for i, row := range counts {
		if len(row) != devices {
			return Plan{}, biz.ErrCoverageIncomplete
		}
		for j, n := range row {
			if n < 0 {
				return Plan{}, biz.ErrCoverageIncomplete
			}
			if n > MaxCandidates-total {
				return Plan{}, biz.ErrQueryPointsExceeded.WithMetadata("limit", "50000000")
			}
			total += n
			sums[j] += n
		}
		p.Left[i] = slices.Clone(row)
	}
	var group int64
	for i, n := range sums {
		if i > 0 && group+n > MaxRows {
			p.Groups = append(p.Groups, i)
			group = 0
		}
		group += n
	}
	p.Groups = append(p.Groups, devices)
	p.Large = total > MaxRows || p.statements() > MaxStatements
	return p, nil
}

func (p *Plan) statements() int {
	counts := p.Counts
	estimated := len(counts)
	for i := range p.Groups {
		begin, end := p.bounds(i)
		for _, row := range counts {
			estimated += int((sum(row[begin:end]) + 999) / 1000)
		}
	}
	return estimated
}

func (p *Plan) bounds(group int) (int, int) {
	if group == 0 {
		return 0, p.Groups[0]
	}
	return p.Groups[group-1], p.Groups[group]
}

func sum(row []int64) int64 {
	var n int64
	for _, v := range row {
		n += v
	}
	return n
}

func (p *Plan) valid(dbs, devices int) bool {
	if len(p.Counts) != dbs || len(p.Left) != dbs || len(p.Cursors) != dbs || p.Group < 0 || p.Group >= len(p.Groups) {
		return false
	}
	plan, err := NewPlan(p.Counts, devices)
	if err != nil || !slices.Equal(plan.Groups, p.Groups) || plan.Large != p.Large {
		return false
	}
	return p.remainingValid(devices)
}

func (p *Plan) remainingValid(devices int) bool {
	start, end := p.bounds(p.Group)
	for i, row := range p.Left {
		if len(row) != devices {
			return false
		}
		for j, n := range row {
			if n < 0 || n > p.Counts[i][j] || j < start && n != 0 || j >= end && n != p.Counts[i][j] {
				return false
			}
		}
	}
	return true
}

// Head 是同一毫秒内单台设备当前获胜的非空值。
type Head struct {
	ReceiveTS int64
	MID       uuid.UUID
	Value     any
}

// State 为跨调用保留的统计量，仅私有对象可以保存。批次尚未越过的毫秒不能提前计数。
type State struct {
	Metrics   []analytics.Metric
	Winners   map[int]Head
	PendingTS *int64
}

func (s *State) flush() error {
	if s.PendingTS == nil {
		return nil
	}
	for i, h := range s.Winners {
		if err := s.Metrics[i].Add(*s.PendingTS, h.Value); err != nil {
			return err
		}
	}
	s.PendingTS = nil
	clear(s.Winners)
	return nil
}

func (s *State) put(i int, x Candidate) error {
	ts := x.TS.UnixMilli()
	if s.PendingTS != nil && *s.PendingTS > ts {
		return biz.ErrCoverageIncomplete
	}
	if s.PendingTS != nil && *s.PendingTS < ts {
		if err := s.flush(); err != nil {
			return err
		}
	}
	if s.PendingTS == nil {
		s.PendingTS = new(ts)
	}
	if s.Winners == nil {
		s.Winners = make(map[int]Head)
	}
	prev, ok := s.Winners[i]
	received := x.Received.UnixMilli()
	if !ok || received > prev.ReceiveTS || received == prev.ReceiveTS && bytes.Compare(x.MID[:], prev.MID[:]) > 0 {
		s.Winners[i] = Head{ReceiveTS: received, MID: x.MID, Value: x.Value}
	}
	return nil
}

func (s *State) results(req *Request) ([]Result, error) {
	out := make([]Result, len(req.Devices))
	for i, m := range s.Metrics {
		v, err := m.Value(req.Function)
		if err != nil {
			return nil, err
		}
		out[i] = Result{DeviceID: req.Devices[i], Count: m.Count, Value: v}
	}
	return out, nil
}
