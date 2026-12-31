package biz

import (
	"cmp"
	"encoding/json/jsontext"
	"errors"
	"slices"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// verdict 是单个元素的纯函数判定。err 只用于平台侧的故障，已确定编号的 REPLY 仍可先发布。
type verdict struct {
	code                             alink.Code
	reason, identifier               string
	events                           []Event
	dropped                          []string
	droppedProperties, droppedEvents int
	recheck                          bool
	err                              error
}

func failure(code alink.Code) verdict {
	v := verdict{code: code}
	switch code {
	case alink.CodeInvalidParams:
		v.reason = "invalid_params"
	case alink.CodeTooLarge:
		v.reason = "too_large"
	case alink.CodeTSLNotPublished:
		v.reason = "tsl_not_published"
	case alink.CodeInvalidTimestamp:
		v.reason = "time_invalid"
	case alink.CodePropertyNotFound, alink.CodeEventNotFound:
		v.reason, v.recheck = "tsl_rejected", true
	case alink.CodePropertyType, alink.CodePropertyRange, alink.CodeEventParams:
		v.reason = "tsl_rejected"
	case alink.CodeUnsupported:
		v.reason = "not_implemented"
	case alink.CodePreconditionFailed:
		v.reason = "feature_disabled"
	case alink.CodeNotFound:
		v.reason = "product_not_found"
	case alink.CodeScriptNotFound:
		v.reason = "script_missing"
	case alink.CodeScriptTimeout:
		v.reason = "script_timeout"
	case alink.CodeScriptFailed:
		v.reason = "script_failed"
	case alink.CodeForbidden:
		v.reason = "simulated_forbidden"
	default:
		v.reason = "invalid_payload"
	}
	return v
}

func baseEvent(e Envelope) Event {
	ev := Event{
		Identity: e.Identity, MID: e.MID, ReceiveTime: e.ReceiveTime, EventTime: e.ReceiveTime,
		Simulated: e.Simulated, TraceParent: e.TraceParent,
	}
	if e.Delivery != nil {
		ev.Source = e.Delivery.SourcePosition
	}
	return ev
}

// EffectiveThreshold 返回规范化实际采用的阈值，缺省为一小时。
func (c ProductConfig) EffectiveThreshold() time.Duration {
	return cmp.Or(c.LateThreshold, time.Hour)
}

func (p Product) timedEvent(e Envelope, t sampleTime) Event {
	ev := baseEvent(e)
	ev.EventTime, ev.Corrected = t.at, t.corrected
	ev.Backfill = e.ReceiveTime.Sub(t.at) > p.Config.EffectiveThreshold()
	return ev
}

func normalize(e Envelope, product Product, msg *packet) verdict {
	switch {
	case msg.mismatch:
		return verdict{code: alink.CodeBadRequest, reason: "method_mismatch"}
	case msg.invalid != 0:
		return failure(msg.invalid)
	case msg.isReply:
		return normalizeReply(e, product, msg)
	case product.Model.Err != nil:
		return verdict{err: product.Model.Err}
	case product.Model.Validator == nil:
		return failure(alink.CodeTSLNotPublished)
	}
	top, ok := readTime(msg.request.Timestamp, e.ReceiveTime)
	if !ok {
		return failure(alink.CodeInvalidTimestamp)
	}
	if msg.request.Params.Kind() != '{' {
		return failure(alink.CodeInvalidParams)
	}
	switch msg.kind {
	case topic.KindPropertyPost:
		return properties(e, product, msg.request.Params, top, false)
	case topic.KindEventPost:
		pt := point(msg.identifier, msg.request.Params, true, false)
		if pt.value == nil {
			return failure(alink.CodeInvalidParams)
		}
		return normalizePoints(e, product, top, []inputPoint{pt}, mode{})
	case topic.KindBatchPost:
		return batch(e, product, msg.request.Params, top)
	default:
		return failure(alink.CodeUnsupported)
	}
}

func normalizeReply(e Envelope, p Product, msg *packet) verdict {
	r := msg.reply
	ev := baseEvent(e)
	ev.Command = &CommandReply{
		ID: r.ID, Method: msg.method,
		Code: int32(r.Code), Message: r.Msg, DataJSON: string(r.Data),
	}
	if !p.Config.NumericID {
		ev.Command.CommandMID = r.ID
	}
	v := verdict{code: alink.CodeOK, events: []Event{ev}}
	if msg.kind != topic.KindPropertyGet || r.Code != alink.CodeOK || r.Data.Kind() != '{' {
		return v
	}
	if p.Model.Validator == nil || p.Model.Err != nil {
		v.err = p.Model.Err
		return v
	}
	attrs := properties(e, p, r.Data, sampleTime{at: e.ReceiveTime}, true)
	attrs.events = append(v.events, attrs.events...)
	return attrs
}

type mode struct {
	batch, lenient bool
}

type accumulator struct {
	verdict
	product Product
	env     Envelope
	mode    mode
	top     sampleTime
	groups  map[int64]int
	reports []Event
}

func normalizePoints(e Envelope, product Product, top sampleTime, points []inputPoint, m mode) verdict {
	a := accumulator{verdict: verdict{code: alink.CodeOK}, env: e, product: product, top: top, mode: m}
	for _, pt := range points {
		if !a.accept(pt) {
			break
		}
	}
	return a.result()
}

func (a *accumulator) accept(pt inputPoint) bool {
	t, ok := pt.when(a.top, a.env.ReceiveTime)
	if !ok {
		return a.drop(pt, alink.CodeInvalidTimestamp)
	}
	if pt.event {
		level, raw, err := a.product.Model.Validator.Event(pt.id, pt.value)
		if err != nil {
			return a.drop(pt, valueCode(err))
		}
		ev := a.product.timedEvent(a.env, t)
		ev.Report = &Report{ID: pt.id, Level: level.String(), ParamsJSON: string(raw)}
		a.reports = append(a.reports, ev)
		return true
	}
	value, err := a.product.Model.Validator.Property(pt.id, pt.value)
	if err != nil {
		return a.drop(pt, valueCode(err))
	}
	a.addProperty(Point{Identifier: pt.id, Value: value, Time: t.at}, t)
	return true
}

func valueCode(err error) alink.Code {
	if e, ok := errors.AsType[*tsl.ValueError](err); ok {
		return e.Code
	}
	return alink.CodeInvalidParams
}

func (a *accumulator) drop(pt inputPoint, code alink.Code) bool {
	f := failure(code)
	if !a.mode.lenient {
		f.identifier = clip(pt.id, tsl.MaxIdentifierLen)
		a.verdict = f
		return false
	}
	a.recheck = a.recheck || f.recheck
	if len(a.dropped) < maxPoints {
		a.dropped = append(a.dropped, pt.label(a.mode.batch))
	}
	if pt.event {
		a.droppedEvents++
	} else {
		a.droppedProperties++
	}
	return true
}

func (a *accumulator) addProperty(pt Point, t sampleTime) {
	key := a.top
	if a.mode.batch {
		key = t
	}
	if a.groups == nil {
		a.groups = make(map[int64]int)
	}
	ms := key.at.UnixMilli()
	i, ok := a.groups[ms]
	if !ok {
		i = len(a.events)
		a.groups[ms] = i
		ev := a.product.timedEvent(a.env, key)
		ev.ModelVersion = a.product.Config.ModelVersion
		a.events = append(a.events, ev)
	}
	group := &a.events[i]
	// 设备时间只有毫秒精度。显式时间先到、同毫秒的校时点后到时，整组统一为原始接收时刻。
	if a.mode.batch && t.corrected && !group.Corrected {
		group.EventTime = t.at
		for j := range group.Points {
			group.Points[j].Time = t.at
		}
	}
	group.Corrected = group.Corrected || t.corrected
	// 只有批量上报能给出同名的多个点，其他报文的重复键在解析时已被拒绝。
	if a.mode.batch {
		pt.Time = group.EventTime
		if j := slices.IndexFunc(group.Points, func(p Point) bool { return p.Identifier == pt.Identifier }); j >= 0 {
			group.Points[j].Value = overlay(group.Points[j].Value, pt.Value)
			return
		}
	}
	// 保留原报文的补传判定。点时间只使用经过校正的毫秒值，不信任设备自报的资格。
	pt.RuleEligible = !a.env.Detached() && Eligible(group.Simulated, group.Backfill, group.ReceiveTime, pt.Time,
		a.product.Config.EffectiveThreshold())
	group.Points = append(group.Points, pt)
}

// overlay 合并同一时刻的两个取值，与时序库按列覆盖的结果一致：struct 逐字段取靠后的值，其他类型整体取靠后的值。
func overlay(prev, next tsl.Value) tsl.Value {
	if next.Type != tsl.TypeStruct {
		return next
	}
	later := make(map[string]jsontext.Value)
	for id, raw := range members(next.JSON) {
		later[id] = raw
	}
	merged := make(jsontext.Value, 0, len(prev.JSON)+len(next.JSON))
	merged = append(merged, '{')
	add := func(id string, raw jsontext.Value) {
		if len(merged) > 1 {
			merged = append(merged, ',')
		}
		// 字段名已通过物模型校验，只含字母、数字与下划线，不需要转义。
		merged = append(append(append(merged, '"'), id...), '"', ':')
		merged = append(merged, raw...)
	}
	for id, raw := range members(prev.JSON) {
		if v, ok := later[id]; ok {
			raw = v
			delete(later, id)
		}
		add(id, raw)
	}
	for id, raw := range members(next.JSON) {
		if _, ok := later[id]; ok {
			add(id, raw)
		}
	}
	merged = append(merged, '}')
	next.JSON = merged
	return next
}

// Eligible 用原接收时间与已选阈值逐点判定，区间两端均闭。
func Eligible(simulated, backfill bool, received, sampled time.Time, threshold time.Duration) bool {
	age := received.UnixMilli() - sampled.UnixMilli()
	return !simulated && !backfill && age >= 0 && age <= threshold.Milliseconds()
}

func (a *accumulator) result() verdict {
	if a.code != alink.CodeOK {
		return a.verdict
	}
	if len(a.events) > 0 {
		a.events[0].Dropped = a.dropped
	}
	a.events = append(a.events, a.reports...)
	return a.verdict
}
