package query

import (
	"cmp"
	"math/big"
)

// summary 合并同一设备、列与窗口在不同档位库的统计量。
type summary struct {
	Bucket
	weighted, total, span float64
	parts                 int
}

func (s *summary) add(b Bucket) {
	d := float64(b.LastTS - b.FirstTS)
	s.weighted += d * b.TWA
	s.total += b.TWA
	s.span += d
	s.parts++
	if s.Count == 0 {
		s.Bucket = b
		return
	}
	s.Count += b.Count
	s.Sum += b.Sum
	if compare(b.Min, s.Min) < 0 {
		s.Min = b.Min
	}
	if compare(b.Max, s.Max) > 0 {
		s.Max = b.Max
	}
	if b.FirstTS <= s.FirstTS {
		s.FirstTS, s.First = b.FirstTS, b.First
	}
	if b.LastTS >= s.LastTS {
		s.LastTS, s.Last = b.LastTS, b.Last
	}
}

func compare(x, y any) int {
	switch a := x.(type) {
	case int64:
		b, _ := y.(int64)
		return cmp.Compare(a, b)
	case float64:
		b, _ := y.(float64)
		return cmp.Compare(a, b)
	default:
		return 0
	}
}

func difference(x, y any) float64 {
	if a, ok := x.(int64); ok {
		b, _ := y.(int64)
		// 两个 long 相减可能超出 int64 范围，也不能在相减前转为丢失低位的浮点数。
		d, _ := new(big.Int).Sub(big.NewInt(a), big.NewInt(b)).Float64()
		return d
	}
	a, _ := x.(float64)
	b, _ := y.(float64)
	return a - b
}

func (s *summary) value(fn Function) any {
	switch fn {
	case Average:
		return s.Sum / float64(s.Count)
	case Minimum:
		return s.Min
	case Maximum:
		return s.Max
	case Sum:
		return s.Sum
	case Count:
		return s.Count
	case First:
		return s.First
	case Last:
		return s.Last
	case TimeWeighted:
		if s.span == 0 {
			return s.total / float64(s.parts)
		}
		return s.weighted / s.span
	case Spread:
		return difference(s.Max, s.Min)
	case Difference:
		return difference(s.Last, s.First)
	default:
		return nil
	}
}

func (w Windows) samples(table map[windowKey]*summary, key windowKey, fn Function, fill Fill) []Sample {
	rows := make([]Sample, 0, w.Count)
	for i := range w.Count {
		key.ts = w.First + int64(i)*w.Step
		row := Sample{TS: key.ts}
		switch s := table[key]; {
		case s != nil:
			row.Value = s.value(fn)
		case fill == 0 || fill == None:
			continue
		case fn == Count:
			row.Value = int64(0)
		}
		rows = append(rows, row)
	}
	if fn != Count {
		fillGaps(rows, fill)
	}
	return rows
}

// 逐段处理连续空窗口。仅两端真实的取值参与插值，避免舍入误差逐点累积。
func fillGaps(rows []Sample, fill Fill) {
	prev := -1
	for i := 0; i <= len(rows); i++ {
		if i < len(rows) && rows[i].Value == nil {
			continue
		}
		for j := prev + 1; j < i; j++ {
			switch {
			case fill == Previous && prev >= 0:
				rows[j].Value = rows[prev].Value
			case fill == Next && i < len(rows):
				rows[j].Value = rows[i].Value
			case fill == Linear && prev >= 0 && i < len(rows):
				rows[j].Value = interpolate(rows[prev].Value, rows[i].Value, int64(j-prev), int64(i-prev))
			}
		}
		prev = i
	}
}

func interpolate(x, y any, index, distance int64) any {
	if a, ok := x.(int64); ok {
		b, _ := y.(int64)
		// 先做有理数加权，再按绝对值四舍五入，避免接近 long 上界时转换为浮点数溢出。
		left := new(big.Int).Mul(big.NewInt(a), big.NewInt(distance-index))
		right := new(big.Int).Mul(big.NewInt(b), big.NewInt(index))
		n := new(big.Int).Add(left, right)
		sign := n.Sign()
		n.Abs(n)
		n.Add(n, big.NewInt(distance/2))
		n.Quo(n, big.NewInt(distance))
		if sign < 0 {
			n.Neg(n)
		}
		return n.Int64()
	}
	a, _ := x.(float64)
	b, _ := y.(float64)
	t := float64(index) / float64(distance)
	return a*(1-t) + b*t
}
