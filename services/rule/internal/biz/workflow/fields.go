package workflow

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/protocol/alink"
)

// MaxInputFields 限制单次展开的字段数。属性输入还要为每个根属性保留一个位置。
const MaxInputFields = alink.MaxExpandedFields

// ParseFields 用固定下标和结构字段展开物模型值。API 和脚本仍用仅接受标量对象的 ParseObject。
func ParseFields(key string, data []byte) (map[string]ruleengine.Reading, error) {
	out := make(map[string]ruleengine.Reading)
	if len(key) > 128 || strings.ContainsAny(key, ".[]") ||
		len(data) > 256<<10 || !jsontext.Value(data).IsValid() || !expandField(out, key, data, 0) {
		return nil, invalid("报文字段嵌套、路径或值非法")
	}
	return out, nil
}

func expandField(out map[string]ruleengine.Reading, key string, raw jsontext.Value, depth int) bool {
	if depth > 8 || len(key) > 512 || len(out) >= MaxInputFields {
		return false
	}
	switch raw.Kind() {
	case '{':
		return expandObject(out, key, raw, depth)
	case '[':
		var array []jsontext.Value
		if key == "" || json.Unmarshal(raw, &array) != nil {
			return false
		}
		for i, val := range array {
			if !expandField(out, key+"["+strconv.Itoa(i)+"]", val, depth+1) {
				return false
			}
		}
	default:
		if key == "" {
			return false
		}
		v, ok := parseField(raw)
		if !ok || !v.Valid() {
			return false
		}
		out[key] = ruleengine.Reading{Value: v, Complete: true}
	}
	return true
}

// parseField 把超出 int64 的整数按浮点数接收。它只可能来自 float、double：绝对值小于 1e21 时可以不带小数点和指数，
// 而大的 long 用字符串表示。
func parseField(raw jsontext.Value) (ruleengine.Value, bool) {
	v, ok := parseScalar(raw)
	if ok || raw.Kind() != '0' {
		return v, ok
	}
	d, err := strconv.ParseFloat(string(raw), 64)
	return ruleengine.Value{Type: ruleengine.Double, Double: d}, err == nil
}

func expandObject(out map[string]ruleengine.Reading, key string, raw jsontext.Value, depth int) bool {
	var obj map[string]jsontext.Value
	if json.Unmarshal(raw, &obj) != nil {
		return false
	}
	for name, val := range obj {
		if name == "" || len(name) > 128 || strings.ContainsAny(name, ".[]") {
			return false
		}
		if key != "" {
			name = key + "." + name
		}
		if !expandField(out, name, val, depth+1) {
			return false
		}
	}
	return true
}
