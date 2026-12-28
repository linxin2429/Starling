package analytics

import (
	"math"
	"math/big"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// Metric 为一条数值序列的完整统计分量。Integer 非空时保存尚未舍入的宽整数和。
type Metric struct {
	Count                 int64
	Min, Max, First, Last any
	FirstTS, LastTS       int64
	Sum, Compensation     float64
	Integer               *big.Int
}

func less(x, y any) bool {
	switch v := x.(type) {
	case int64:
		target, ok := y.(int64)
		return ok && v < target
	case float64:
		target, ok := y.(float64)
		return ok && v < target
	default:
		return false
	}
}

// Numeric 验证值来自已规范化的数值列。
func Numeric(v any) bool {
	switch n := v.(type) {
	case int64:
		return true
	case float64:
		return finite(n)
	default:
		return false
	}
}

// Consistent 检查暂存或读库后的统计分量类型、首末边界和有限性。
func (m Metric) Consistent() bool {
	if !finite(m.Sum) || !finite(m.Compensation) || m.Count < 0 {
		return false
	}
	if m.Count == 0 {
		return m == Metric{}
	}
	if m.LastTS < m.FirstTS || m.Count > m.LastTS-m.FirstTS+1 {
		return false
	}
	_, integer := m.First.(int64)
	for _, v := range []any{m.Min, m.Max, m.First, m.Last} {
		_, isInt := v.(int64)
		if !Numeric(v) || isInt != integer {
			return false
		}
	}
	return !less(m.First, m.Min) && !less(m.Max, m.First) && !less(m.Last, m.Min) && !less(m.Max, m.Last)
}

// Add 对已去重且严格递增的一条观测计数。浮点用 Neumaier 补偿，整数在最终输出前不降精度。
func (m *Metric) Add(ts int64, v any) error {
	if !Numeric(v) || m.Count > 0 && ts <= m.LastTS {
		return biz.ErrCoverageIncomplete
	}
	n, integer := v.(int64)
	if m.Count == 0 {
		m.First, m.FirstTS, m.Min, m.Max = v, ts, v, v
		if integer {
			m.Integer = new(big.Int)
		}
	}
	if (m.Integer != nil) != integer {
		return biz.ErrCoverageIncomplete
	}
	if less(v, m.Min) {
		m.Min = v
	}
	if less(m.Max, v) {
		m.Max = v
	}
	m.Last, m.LastTS = v, ts
	m.Count++
	if integer {
		m.Integer.Add(m.Integer, big.NewInt(n))
		return nil
	}
	x, _ := v.(float64)
	return m.accumulate(x)
}

func (m *Metric) accumulate(x float64) error {
	total := m.Sum + x
	if math.Abs(m.Sum) >= math.Abs(x) {
		m.Compensation += (m.Sum - total) + x
	} else {
		m.Compensation += (x - total) + m.Sum
	}
	if !finite(total) || !finite(m.Compensation) {
		return biz.ErrUnavailable
	}
	m.Sum = total
	return nil
}

// Append 将已证实时段互不相交的统计量按时间归并，不累加各段均值。
func (m *Metric) Append(next Metric) error {
	if !next.Consistent() {
		return biz.ErrCoverageIncomplete
	}
	if next.Count == 0 {
		return nil
	}
	if m.Count == 0 {
		*m = next
		return nil
	}
	_, a := m.First.(int64)
	_, b := next.First.(int64)
	if a != b || m.LastTS >= next.FirstTS {
		return biz.ErrCoverageIncomplete
	}
	if less(next.Min, m.Min) {
		m.Min = next.Min
	}
	if less(m.Max, next.Max) {
		m.Max = next.Max
	}
	m.Last, m.LastTS = next.Last, next.LastTS
	m.Count += next.Count
	if m.Integer != nil && next.Integer != nil {
		m.Integer = new(big.Int).Add(m.Integer, next.Integer)
		return nil
	}
	if m.Integer != nil {
		m.Sum, _ = m.Integer.Float64()
		m.Integer = nil
	}
	return m.accumulate(next.Total())
}

// Total 只有最终输出或合并数据库统计时才转换为双精度。
func (m Metric) Total() float64 {
	if m.Integer != nil {
		v, _ := m.Integer.Float64()
		return v
	}
	return m.Sum + m.Compensation
}

// Value 按请求函数输出，空窗仅 COUNT 返回 0。
func (m Metric) Value(fn query.Function) (any, error) {
	if fn == query.Count {
		return m.Count, nil
	}
	if m.Count == 0 {
		return nil, nil
	}
	switch fn {
	case query.Minimum:
		return m.Min, nil
	case query.Maximum:
		return m.Max, nil
	case query.First:
		return m.First, nil
	case query.Last:
		return m.Last, nil
	case query.Sum, query.Average:
		sum := m.Total()
		if !finite(sum) {
			return nil, biz.ErrUnavailable
		}
		if fn == query.Average {
			return sum / float64(m.Count), nil
		}
		return sum, nil
	default:
		return nil, biz.ErrAggregationUnsupported
	}
}
