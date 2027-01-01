package biz

import (
	"bytes"
	"encoding/json/jsontext"
	"fmt"

	"github.com/linxin2429/Starling/protocol/alink"
)

// properties 规范化属性集合。get 为真时按 get_reply 处理：逐个按直接取值校验，不拆 value 包装，
// 不使用报文内时间，也不施加 property/post 的属性数上限；展开字段超限时同样不产出 PROPERTY。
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
	v := a.result()
	if len(v.events) == 0 {
		return v
	}
	over, err := overFieldLimit(v.events[0].Points)
	if err != nil {
		return verdict{err: err}
	}
	if !over {
		return v
	}
	rejected := failure(alink.CodeTooLarge)
	rejected.recheck = v.recheck
	if get {
		rejected.droppedProperties = v.droppedProperties + len(v.events[0].Points)
	}
	return rejected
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
	v := normalizePoints(e, p, top, points, mode{batch: true, lenient: p.Config.Lenient})
	// 只计校时、丢弃和同名合并后的最终取值。有一组超限时，整条请求都不能发布。
	for i := range v.events {
		over, err := overFieldLimit(v.events[i].Points)
		if err != nil {
			return verdict{err: err}
		}
		if over {
			rejected := failure(alink.CodeTooLarge)
			rejected.recheck = v.recheck
			return rejected
		}
	}
	return v
}

func overFieldLimit(points []Point) (bool, error) {
	// 每个属性占一个根字段。结构化 JSON 中每个标量至少占一字节，后面还有分隔符或结束符。
	// 上界未超限的采样组不需要再解析。
	upper := len(points)
	for i := range points {
		upper += len(points[i].Value.JSON) / 2
	}
	if upper <= alink.MaxExpandedFields {
		return false, nil
	}
	remaining := alink.MaxExpandedFields - len(points)
	var decoder jsontext.Decoder
	for i := range points {
		raw := points[i].Value.JSON
		if len(raw) == 0 {
			continue
		}
		decoder.Reset(bytes.NewBuffer(raw))
		n, err := scalarPaths(&decoder)
		if err != nil {
			return false, err
		}
		remaining -= n
		if remaining < 0 {
			return true, nil
		}
	}
	return false, nil
}

// scalarPaths 只数规范化 struct、array 中的标量，不为路径字符串和字段表分配空间。
func scalarPaths(d *jsontext.Decoder) (int, error) {
	n := 0
	for {
		tok, err := d.ReadToken()
		if err != nil {
			return 0, fmt.Errorf("%w: 结构化属性在偏移 %d 处无法解析", ErrEventInvalid, d.InputOffset())
		}
		switch tok.Kind() {
		case '{', '[':
			continue
		case '}', ']':
			if d.StackDepth() == 0 {
				return n, nil
			}
		default:
			// 对象内键和值各占一个位置，奇数位置为键。
			if kind, pos := d.StackIndex(d.StackDepth()); kind != '{' || pos%2 == 0 {
				n++
			}
		}
	}
}
