package sink

import (
	jsonopts "encoding/json"
	"encoding/json/v2"
)

// Encode 序列化受控的内部快照，时长固定编码为纳秒，字段排序固定以便重算摘要。
func Encode(v any) ([]byte, error) {
	return json.Marshal(v, json.Deterministic(true), json.FormatNilSliceAsNull(true),
		jsonopts.FormatDurationAsNano(true))
}

// Decode 解析内部快照，无法识别的新配置必须拒绝使用。
func Decode(b []byte, v any) error {
	return json.Unmarshal(b, v, json.RejectUnknownMembers(true), jsonopts.FormatDurationAsNano(true))
}
