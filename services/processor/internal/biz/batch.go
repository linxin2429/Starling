package biz

import (
	"encoding/json/jsontext"

	"github.com/linxin2429/Starling/protocol/alink"
)

// properties 为 get_reply 逐个处理直接取值，不拆 value 包装，不使用报文内时间，也不施加 property/post 的上限。
func properties(e Envelope, p Product, body jsontext.Value, top sampleTime, get bool) verdict {
	a := accumulator{
		verdict: verdict{code: alink.CodeOK}, env: e, product: p, top: top,
		mode: mode{lenient: p.Config.Lenient || get},
	}
	n := 0
	for id, raw := range members(body) {
		n++
		if !get && n > maxProperties {
			return failure(alink.CodeTooLarge)
		}
		// 严格模式仍先核对总数，记录的首个值错误不能覆盖数量错误。
		if a.code != alink.CodeOK {
			continue
		}
		pt := inputPoint{id: id, value: raw}
		if !get {
			pt = point(id, raw, false, true)
		}
		a.accept(pt)
	}
	return a.result()
}

// visitBatch 先检查整条消息的结构，按输入顺序留下有限条数据供校验。结构错误优先于数量错误。
func visitBatch(body jsontext.Value) ([]inputPoint, bool) {
	var points []inputPoint
	for field, group := range members(body) {
		if field != "properties" && field != "events" {
			continue
		}
		if group.Kind() != '{' {
			return nil, false
		}
		var ok bool
		points, ok = addSamples(points, group, field == "events")
		if !ok {
			return nil, false
		}
	}
	return points, true
}

func addSamples(points []inputPoint, group jsontext.Value, event bool) ([]inputPoint, bool) {
	for id, samples := range members(group) {
		if samples.Kind() != '[' {
			return nil, false
		}
		for _, raw := range members(samples) {
			pt := point(id, raw, event, false)
			if pt.value == nil || pt.sample == nil {
				return nil, false
			}
			if len(points) <= maxPoints {
				points = append(points, pt)
			}
		}
	}
	return points, true
}

func batch(e Envelope, p Product, body jsontext.Value, top sampleTime) verdict {
	points, valid := visitBatch(body)
	if !valid {
		return failure(alink.CodeInvalidParams)
	}
	if len(points) > maxPoints {
		return failure(alink.CodeTooLarge)
	}
	return normalizePoints(e, p, top, points, mode{batch: true, lenient: p.Config.Lenient})
}
