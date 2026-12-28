// Package stage 只处理私有暂存对象，所有对象键按租户、用途及内部 UUID 生成。
package stage

import (
	"math/big"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
)

func number(v any) *datav1.PropertyValue {
	switch n := v.(type) {
	case int64:
		return &datav1.PropertyValue{Value: &datav1.PropertyValue_IntValue{IntValue: n}}
	case float64:
		return &datav1.PropertyValue{Value: &datav1.PropertyValue_DoubleValue{DoubleValue: n}}
	default:
		return nil
	}
}

func value(v *datav1.PropertyValue) any {
	switch x := v.GetValue().(type) {
	case *datav1.PropertyValue_IntValue:
		return x.IntValue
	case *datav1.PropertyValue_DoubleValue:
		return x.DoubleValue
	default:
		return nil
	}
}

func encodeMetric(m analytics.Metric, final bool) (*datav1.StagedMetric, error) {
	if !m.Consistent() {
		return nil, biz.ErrUnavailable
	}
	x := &datav1.StagedMetric{
		SampleCount: m.Count, Minimum: number(m.Min), Maximum: number(m.Max), First: number(m.First),
		Last: number(m.Last), FirstTs: m.FirstTS, LastTs: m.LastTS, ValueSum: m.Total(),
	}
	if !final {
		x.ValueSum, x.Compensation = m.Sum, m.Compensation
		if m.Integer != nil {
			x.IntegerSum = m.Integer.String()
		}
	}
	return x, nil
}

func validShape(x *datav1.StagedMetric, final bool) bool {
	if x == nil || final && (x.IntegerSum != "" || x.Compensation != 0) {
		return false
	}
	return x.SampleCount != 0 || x.First == nil && x.Last == nil && x.Minimum == nil && x.Maximum == nil
}

func decodeMetric(x *datav1.StagedMetric, final bool) (analytics.Metric, error) {
	if !validShape(x, final) {
		return analytics.Metric{}, biz.ErrUnavailable
	}
	m := analytics.Metric{
		Count: x.SampleCount, Min: value(x.Minimum), Max: value(x.Maximum),
		First: value(x.First), Last: value(x.Last), FirstTS: x.FirstTs, LastTS: x.LastTs,
		Sum: x.ValueSum, Compensation: x.Compensation,
	}
	if x.IntegerSum != "" {
		// 十进制有符号 128 位值至多 40 字节，先限长再分配大整数。
		if len(x.IntegerSum) > 40 {
			return analytics.Metric{}, biz.ErrUnavailable
		}
		n, ok := new(big.Int).SetString(x.IntegerSum, 10)
		if !ok || n.BitLen() > 128 || n.String() != x.IntegerSum {
			return analytics.Metric{}, biz.ErrUnavailable
		}
		m.Integer = n
	}
	if !final {
		_, integer := m.First.(int64)
		if integer != (m.Integer != nil) {
			return analytics.Metric{}, biz.ErrUnavailable
		}
	}
	if !m.Consistent() {
		return analytics.Metric{}, biz.ErrUnavailable
	}
	return m, nil
}
