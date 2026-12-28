// Package analytics 实现带租户授权与完整性证明的原始时序分析。
package analytics

import (
	"math"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func invalid(message string) error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, message)
}

// StateParams 指定状态证据来源与有效期。属性状态按原值分段，运行集合只用于累计时长。
type StateParams struct {
	query.Range
	Gap                   time.Duration
	Path                  string
	Running               []string
	Connectivity          bool
	StartEvent, StopEvent string
	Size, Step            int
}

func (p StateParams) source() string {
	if p.Connectivity {
		return coverage.Status
	}
	if p.Path != "" {
		return coverage.Raw
	}
	return coverage.Event
}

func (p StateParams) validate() error {
	if !validGap(p.Gap) || p.Size < 0 || p.Size == 1 || p.Size > 1000 || p.Step < 0 || p.Step > p.Size {
		return invalid("无效的状态窗口")
	}
	return p.validateSource()
}

func (p StateParams) validateSource() error {
	switch p.source() {
	case coverage.Status:
		if p.Path != "" || p.StartEvent != "" || p.StopEvent != "" || len(p.Running) > 0 {
			return invalid("连接状态不能附加属性或事件")
		}
	case coverage.Raw:
		if len(p.Running) > 32 || p.StartEvent != "" || p.StopEvent != "" {
			return invalid("无效的运行值映射")
		}
	case coverage.Event:
		if p.StartEvent == "" || p.StopEvent == "" || p.StartEvent == p.StopEvent || len(p.Running) > 0 {
			return invalid("需要两个不同事件")
		}
	}
	return nil
}

func runningSet(kind tsl.Type, values []string) (map[any]bool, error) {
	switch kind {
	case tsl.TypeInt, tsl.TypeLong, tsl.TypeEnum, tsl.TypeBool:
	default:
		return nil, biz.ErrAggregationUnsupported
	}
	set := make(map[any]bool, len(values))
	for _, text := range values {
		var val any
		if kind == tsl.TypeBool {
			if text != "true" && text != "false" {
				return nil, invalid("运行布尔值须为 true 或 false")
			}
			val = text == "true"
		} else {
			n, err := strconv.ParseInt(text, 10, 64)
			if err != nil || strconv.FormatInt(n, 10) != text ||
				kind != tsl.TypeLong && (n < math.MinInt32 || n > math.MaxInt32) {
				return nil, invalid("运行值须为范围内的规范整数")
			}
			val = n
		}
		if set[val] {
			return nil, invalid("运行值重复")
		}
		set[val] = true
	}
	return set, nil
}

// Segment 的时间为 UTC 毫秒，未知段的 Value 为 nil。
type Segment struct {
	Start, End int64
	Value      any
	Count      int32
	Carried    bool
}

// Transition 只连接间隔不超过上限的两次有效观测。
type Transition struct {
	TS       int64
	From, To any
}

// Frequency 按首次出现顺序给出窗口内每个原始值的次数。
type Frequency struct {
	Value any
	Count int32
}

// CountWindow 按有效观测计数，跨度不参与运行或停机时长合计。
type CountWindow struct {
	Start, End  int64
	Last        any
	Changes     int32
	Frequencies []Frequency
}

// Total 是一个已知原始值的累计毫秒数。
type Total struct {
	Value    any
	Duration int64
}

// States 完整覆盖请求区间。只有 HasRunning 时才返回运行和停机时长。
type States struct {
	Segments                    []Segment
	Transitions                 []Transition
	Totals                      []Total
	Windows                     []CountWindow
	Running, Stopped, Unknown   int64
	HasRunning, LookbackClipped bool
	Prefix                      *coverage.Prefix
}

type observation struct {
	ts, epoch, rank int64
	value           any
}

func (o observation) newer(prev observation) bool {
	return o.epoch > prev.epoch || o.epoch == prev.epoch && o.rank > prev.rank
}

type stateBuilder struct {
	start, end, gap, at int64
	size, step, points  int
	running             map[any]bool
	prev                observation
	block               []observation
	totals              map[any]int
	out                 States
}

func newStates(p StateParams, running map[any]bool) *stateBuilder {
	step := p.Step
	if step == 0 {
		step = p.Size
	}
	return &stateBuilder{
		start: p.Start.UnixMilli(), end: p.End.UnixMilli(), at: p.Start.UnixMilli(), gap: p.Gap.Milliseconds(),
		size: p.Size, step: step, running: running, totals: make(map[any]int),
		out: States{HasRunning: len(running) > 0},
	}
}

// add 只接收同一毫秒归并后的获胜观测。连接代次跨过长空档后仍保留。
func (b *stateBuilder) add(o observation) error {
	if o.ts >= b.end {
		return nil
	}
	prev := b.prev
	if prev.value != nil && o.ts <= prev.ts {
		return biz.ErrUnavailable
	}
	if o.epoch > 0 && !o.newer(prev) {
		return nil
	}
	if o.ts >= b.start {
		b.advance(o.ts)
		if prev.value != nil && o.ts-prev.ts <= b.gap {
			if o.value != prev.value {
				b.out.Transitions = append(b.out.Transitions, Transition{TS: o.ts, From: prev.value, To: o.value})
				b.points++
			}
		} else {
			b.block = b.block[:0]
		}
		if b.size > 0 {
			b.count(o)
		}
	}
	b.prev = o
	return b.check()
}

func (b *stateBuilder) check() error {
	if b.points > 10000 {
		return biz.ErrQueryPointsExceeded.WithMetadata("limit", "10000")
	}
	return nil
}

func (b *stateBuilder) finish() (States, error) {
	b.advance(b.end)
	if err := b.check(); err != nil {
		return States{}, err
	}
	return b.out, nil
}

func (b *stateBuilder) advance(end int64) {
	if b.prev.value != nil {
		b.segment(min(end, b.prev.ts+b.gap), b.prev.value)
	}
	b.segment(end, nil)
}

func (b *stateBuilder) segment(end int64, v any) {
	if end <= b.at {
		return
	}
	duration := end - b.at
	carried := v != nil && b.prev.ts < b.start
	var count int32
	if v == nil {
		b.out.Unknown += duration
	} else {
		if !carried {
			count = 1
		}
		i, ok := b.totals[v]
		if !ok {
			i = len(b.out.Totals)
			b.totals[v] = i
			b.out.Totals = append(b.out.Totals, Total{Value: v})
			b.points++
		}
		b.out.Totals[i].Duration += duration
		if b.running[v] {
			b.out.Running += duration
		} else if b.out.HasRunning {
			b.out.Stopped += duration
		}
	}
	segs := b.out.Segments
	if len(segs) > 0 && segs[len(segs)-1].Value == v {
		last := &segs[len(segs)-1]
		last.End = end
		last.Count += count
	} else {
		b.out.Segments = append(b.out.Segments, Segment{
			Start: b.at, End: end, Value: v,
			Carried: carried, Count: count,
		})
		b.points++
	}
	b.at = end
}

func (b *stateBuilder) count(o observation) {
	b.block = append(b.block, o)
	if len(b.block) < b.size {
		return
	}
	w := CountWindow{Start: b.block[0].ts, End: o.ts, Last: o.value}
	index := make(map[any]int)
	for j, x := range b.block {
		i, ok := index[x.value]
		if !ok {
			i = len(w.Frequencies)
			index[x.value] = i
			w.Frequencies = append(w.Frequencies, Frequency{Value: x.value})
		}
		w.Frequencies[i].Count++
		if j > 0 && x.value != b.block[j-1].value {
			w.Changes++
		}
	}
	b.out.Windows = append(b.out.Windows, w)
	b.points += 1 + len(w.Frequencies)
	b.block = b.block[:copy(b.block, b.block[b.step:])]
}
