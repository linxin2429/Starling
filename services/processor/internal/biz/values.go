package biz

import (
	"bytes"
	"encoding/json/jsontext"
	"iter"
	"time"
	"unicode/utf8"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
)

const (
	maxPoints             = 500
	maxProperties         = 200
	minSampleMillis int64 = 946684800000 // 2000-01-01 00:00:00 UTC
)

// members 顺序遍历已由 alink 校验的 JSON 对象或数组。返回的原文切片指向输入，
// 不能引用 Decoder.ReadValue 的内部缓冲，否则下一次读取就会覆盖已收集的数据点。
func members(raw jsontext.Value) iter.Seq2[string, jsontext.Value] {
	return func(yield func(string, jsontext.Value) bool) {
		d := jsontext.NewDecoder(bytes.NewReader(raw))
		first, err := d.ReadToken()
		if err != nil || (first.Kind() != '{' && first.Kind() != '[') {
			return
		}
		for d.PeekKind() != '}' && d.PeekKind() != ']' {
			var key string
			if first.Kind() == '{' {
				k, err := d.ReadToken()
				if err != nil {
					return
				}
				key = k.String()
			}
			value, err := d.ReadValue()
			if err != nil {
				return
			}
			end := int(d.InputOffset())
			if !yield(key, raw[end-len(value):end:end]) {
				return
			}
		}
	}
}

type inputPoint struct {
	id            string
	value, sample jsontext.Value
	event         bool
}

// point 从包装对象提取 value 与 time；仅 property/post 可以直接使用未包装的属性值。
func point(id string, raw jsontext.Value, event, allowDirect bool) inputPoint {
	p := inputPoint{id: id, event: event}
	if raw.Kind() == '{' {
		for k, v := range members(raw) {
			switch k {
			case "value":
				p.value = v
			case "time":
				p.sample = v
			}
		}
	}
	if allowDirect && p.value == nil {
		p.value, p.sample = raw, nil
	}
	return p
}

// sampleTime 保留越界处理的原因，区分顶层 ts 过早与语法不合法。
type sampleTime struct {
	at               time.Time
	corrected, early bool
}

func readTime(t alink.Timestamp, received time.Time) (sampleTime, bool) {
	if t.IsZero() {
		return sampleTime{at: received}, true
	}
	ms, err := t.Millis()
	if err != nil {
		return sampleTime{}, false
	}
	switch {
	case ms < minSampleMillis:
		return sampleTime{at: received, corrected: true, early: true}, true
	case ms > received.Add(5*time.Minute).UnixMilli():
		return sampleTime{at: received, corrected: true}, true
	default:
		return sampleTime{at: time.UnixMilli(ms).UTC()}, true
	}
}

func (p inputPoint) when(fallback sampleTime, received time.Time) (sampleTime, bool) {
	if p.sample == nil {
		return fallback, !fallback.early
	}
	t, ok := readTime(alink.ParseTimestamp(p.sample), received)
	return t, ok && !t.early
}

// clip 在 UTF-8 字符边界截断，限制错误应答和追踪字段。
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func (p inputPoint) label(batch bool) string {
	id := clip(p.id, tsl.MaxIdentifierLen)
	if id == "" {
		id = "(empty)"
	}
	if batch {
		return id + "@" + clip(string(p.sample), 32)
	}
	return id
}
