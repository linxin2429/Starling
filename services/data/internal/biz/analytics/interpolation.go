package analytics

import (
	"math"
	"math/big"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// Mode 为指定时间网格选取的插值算法。
type Mode int32

// 支持单侧锚点和双侧线性插值。
const (
	Previous Mode = iota + 1
	Next
	Linear
)

// Quality 标明输出点值的实际来源。
type Quality int32

// Observed 保留双侧相同锚点。Missing 不带值或锚点。
const (
	Observed Quality = iota + 1
	Missing
	FromLeft
	FromRight
	FromBoth
)

// Grid 从指定起点开始，右端不输出。
type Grid struct {
	query.Range
	Step, Gap time.Duration
	Mode      Mode
}

// Point 为一个网格时刻及其有效锚点。用质量区分 0 毫秒与缺失。
type Point struct {
	TS, Left, Right int64
	Value           any
	Quality         Quality
}

// Series 按请求顺序返回单台设备单条路径的网格值。
type Series struct {
	DeviceID                          uuid.UUID
	Path                              string
	LookbackClipped, LookaheadClipped bool
	Points                            []Point
}

func validGap(gap time.Duration) bool {
	return gap >= time.Second && gap <= 7*24*time.Hour && gap%time.Millisecond == 0
}

// Validate 在分配结果空间前核对单序列与请求的点数预算。
func (g Grid) Validate(devices, paths int) error {
	if !validGap(g.Gap) || g.Step < time.Second || g.Step%time.Second != 0 || g.Step > 24*time.Hour ||
		g.Mode < Previous || g.Mode > Linear || !g.Start.Before(g.End) {
		return invalid("无效的插值模式、范围或间隔")
	}
	if paths < 1 || paths > 10 || devices < 1 || devices > 100 {
		return invalid("无效的插值路径数或设备数")
	}
	n := (g.End.Sub(g.Start)-1)/g.Step + 1
	if n > 10000 || int64(n)*int64(paths*devices) > 50000 {
		return biz.ErrQueryPointsExceeded
	}
	return nil
}

type gridBuilder struct {
	mode                 Mode
	next, end, gap, step int64
	left                 observation
	points               []Point
}

func (g Grid) builder() *gridBuilder {
	return &gridBuilder{
		next: g.Start.UnixMilli(), end: g.End.UnixMilli(), mode: g.Mode,
		gap: g.Gap.Milliseconds(), step: g.Step.Milliseconds(),
	}
}

// add 在读到右锚点时一次性结清两个锚点间的全部网格点，跨页仅保留左点。
func (b *gridBuilder) add(o observation) error {
	if b.left.value != nil && o.ts <= b.left.ts {
		return biz.ErrUnavailable
	}
	for b.next <= o.ts && b.next < b.end {
		p, err := b.point(o)
		if err != nil {
			return err
		}
		b.points = append(b.points, p)
		b.next += b.step
	}
	b.left = o
	return nil
}

func (b *gridBuilder) point(right observation) (Point, error) {
	t, l := b.next, b.left
	p := Point{TS: t, Quality: Missing}
	switch {
	case right.value != nil && t == right.ts:
		p.Quality, p.Left, p.Right, p.Value = Observed, t, t, right.value
	case b.mode == Previous && l.value != nil && t-l.ts <= b.gap:
		p.Quality, p.Left, p.Value = FromLeft, l.ts, l.value
	case b.mode == Next && right.value != nil && right.ts-t <= b.gap:
		p.Quality, p.Right, p.Value = FromRight, right.ts, right.value
	case b.mode == Linear && l.value != nil && right.value != nil && right.ts-l.ts <= b.gap:
		p.Quality, p.Left, p.Right = FromBoth, l.ts, right.ts
		v, err := blend(l, right, t)
		if err != nil {
			return Point{}, err
		}
		p.Value = v
	}
	return p, nil
}

func blend(l, r observation, t int64) (any, error) {
	width := r.ts - l.ts
	switch a := l.value.(type) {
	case int64:
		b, ok := r.value.(int64)
		if !ok {
			return nil, biz.ErrUnavailable
		}
		x := new(big.Int).Mul(big.NewInt(a), big.NewInt(r.ts-t))
		y := new(big.Int).Mul(big.NewInt(b), big.NewInt(t-l.ts))
		x.Add(x, y)
		// 正负同向加半个分母，再按向零截断一次。
		half := width / 2
		if x.Sign() < 0 {
			half = -half
		}
		x.Add(x, big.NewInt(half))
		return x.Quo(x, big.NewInt(width)).Int64(), nil
	case float64:
		b, ok := r.value.(float64)
		if !ok {
			return nil, biz.ErrUnavailable
		}
		w := float64(t-l.ts) / float64(width)
		var v float64
		if math.Signbit(a) == math.Signbit(b) {
			v = a + (b-a)*w
		} else {
			v = (1-w)*a + w*b
		}
		if !finite(v) {
			return nil, biz.ErrUnavailable
		}
		return v, nil
	default:
		return nil, biz.ErrAggregationUnsupported
	}
}

func finite(n float64) bool { return !math.IsNaN(n) && !math.IsInf(n, 0) }
