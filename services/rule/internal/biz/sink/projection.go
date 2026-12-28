package sink

import (
	"bytes"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// MaxPayload 为映射并编码后的业务体上限。
const MaxPayload = 32 << 10

// Projection 描述一列的来源、输出契约、缺失值与精度。
type Projection struct {
	SourcePath, OutputName, ScalarType string
	Precision                          *int32
	Unit, MissingPolicy, DefaultJSON   string
}

// Content 是各协议共同签名的业务体。只包含经授权的重命名字段和必要的去重信息。
type Content struct {
	MessageID      string                    `json:"messageId"`
	TargetID       string                    `json:"targetId"`
	TargetRevision int64                     `json:"targetRevision"`
	EventTime      time.Time                 `json:"eventTime"`
	SchemaRevision int64                     `json:"schemaRevision"`
	Fields         map[string]jsontext.Value `json:"fields"`
}

var fieldPath = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,15}$`)

func reserved(name string) bool {
	switch strings.ToLower(strings.ReplaceAll(name, "_", "")) {
	case "messageid", "targetid", "targetrevision", "eventtime", "schemarevision", "payload",
		"payloaddigest", "signature",
		"credential", "secret", "token", "password", "authorization", "baggage", "traceparent":
		return true
	default:
		return false
	}
}

func validateProjection(cols []Projection) error {
	if len(cols) < 1 || len(cols) > 64 {
		return ErrEndpoint
	}
	names := make(map[string]bool, len(cols))
	for i, c := range cols {
		key := strings.ToLower(c.OutputName)
		if !c.valid() || names[key] {
			return ErrEndpoint.WithMetadata("field", "projection["+strconv.Itoa(i)+"]")
		}
		names[key] = true
	}
	return nil
}

func (p Projection) valid() bool {
	if !identifier.MatchString(p.OutputName) || reserved(p.OutputName) || len(p.SourcePath) > 256 ||
		!fieldPath.MatchString(p.SourcePath) {
		return false
	}
	for token := range strings.SplitSeq(p.SourcePath, ".") {
		if reserved(token) {
			return false
		}
	}
	return p.validScalar() && p.validMissing()
}

func (p Projection) validScalar() bool {
	switch p.ScalarType {
	case "DOUBLE":
		return p.Precision == nil || *p.Precision >= 0 && *p.Precision <= 15
	case "INT64", "STRING", "BYTES", "BOOL":
		return p.Precision == nil
	default:
		return false
	}
}

func (p Projection) validMissing() bool {
	switch p.MissingPolicy {
	case "", "REJECT", "OMIT":
		return p.DefaultJSON == ""
	case "DEFAULT":
		v := jsontext.Value(p.DefaultJSON)
		return len(v) <= 1024 && v.IsValid() && p.accepts(v)
	default:
		return false
	}
}

func (p Projection) accepts(v jsontext.Value) bool {
	switch p.ScalarType {
	case "STRING":
		return v.Kind() == '"'
	case "BYTES":
		var s string
		if v.Kind() != '"' || json.Unmarshal(v, &s) != nil {
			return false
		}
		b, err := base64.StdEncoding.Strict().DecodeString(s)
		return err == nil && base64.StdEncoding.EncodeToString(b) == s
	case "BOOL":
		return v.Kind() == 't' || v.Kind() == 'f'
	case "INT64":
		var x int64
		return v.Kind() == '0' && json.Unmarshal(v, &x) == nil
	case "DOUBLE":
		var x float64
		return v.Kind() == '0' && json.Unmarshal(v, &x) == nil && p.fitsPrecision(string(bytes.TrimSpace(v)))
	default:
		return false
	}
}

// 不对原始数字做浮点格式化，保留合法的整型精度和原始小数表示。
func (p Projection) fitsPrecision(s string) bool {
	if p.Precision == nil {
		return true
	}
	adjust := 0
	if base, exponent, ok := strings.Cut(strings.ToLower(s), "e"); ok {
		n, err := strconv.ParseInt(exponent, 10, 32)
		if err != nil {
			return false
		}
		s, adjust = base, int(n)
	}
	_, fraction, _ := strings.Cut(s, ".")
	return len(strings.TrimRight(fraction, "0"))-adjust <= int(*p.Precision)
}

// Project 将可信运行时已获准的对象按白名单冻结，拒绝重名、类型漂移与超限，绝不传递其余字段。
func (d *Destination) Project(raw []byte, c Content) ([]byte, error) {
	if len(raw) > 256<<10 || jsontext.Value(raw).Kind() != '{' {
		return nil, ErrEndpoint
	}
	var obj map[string]jsontext.Value
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, ErrEndpoint
	}
	c.Fields = make(map[string]jsontext.Value, len(d.Projection))
	c.SchemaRevision = d.SchemaRevision
	c.EventTime = c.EventTime.UTC()
	for _, col := range d.Projection {
		v, ok := col.extract(obj)
		if !ok {
			return nil, ErrEndpoint.WithMetadata("field", col.OutputName)
		}
		if v != nil {
			c.Fields[col.OutputName] = v
		}
	}
	body, err := json.Marshal(c, json.Deterministic(true))
	if err != nil || len(body) > MaxPayload {
		return nil, ErrEndpoint
	}
	return body, nil
}

// 对运行时已按获准来源命名的扁平值二次核验，不回退查找原始路径或其他别名。
func (p Projection) extract(node map[string]jsontext.Value) (jsontext.Value, bool) {
	v, ok := node[p.OutputName]
	if ok && v.Kind() != 'n' {
		return v, p.accepts(v)
	}
	switch p.MissingPolicy {
	case "DEFAULT":
		return jsontext.Value(p.DefaultJSON), true
	case "OMIT":
		return nil, true
	default:
		return nil, false
	}
}
