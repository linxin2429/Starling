package subscription

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/topic"
)

// Defaults 仅在新建订阅时应用。缩短保留时不能把清零解释成延长。
func (s *Subscription) Defaults() {
	s.Schema = cmp.Or(s.Schema, 1)
	s.Retention.Count = cmp.Or(s.Retention.Count, 300_000)
	s.Retention.Duration = cmp.Or(s.Retention.Duration, MaxAge)
}

// Valid 检查时长和条数。保留边界与 PG 时间精度对齐，不能在落库时被隐式放宽。
func (r Retention) Valid() bool {
	return r.Count > 0 && r.Count <= MaxPositions && r.Duration >= time.Hour &&
		r.Duration <= MaxAge && r.Duration%time.Microsecond == 0
}

// Reduced 只要一个维度缩小，就要求预览和明确接受损失。
func (r Retention) Reduced(old Retention) bool {
	return r.Count < old.Count || r.Duration < old.Duration
}

// Floor 是最新尾部与持久下界决定的最早可能位置。扩容绝不复活旧位置。
func (r Retention) Floor(h Head) int64 {
	return max(1, h.Floor, h.Tail-int64(r.Count)+1)
}

// Expiration 同时受首次持久化、当前保留与消息实际入流时刻约束。
func (r Retention) Expiration(e Entry) time.Time {
	end := e.Created.Add(r.Duration)
	if e.Expires.Before(end) {
		end = e.Expires
	}
	if !e.Published.IsZero() && e.Published.Add(MaxAge).Before(end) {
		end = e.Published.Add(MaxAge)
	}
	return end
}

func validName(name string) bool {
	return strings.TrimSpace(name) != "" && utf8.RuneCountInString(name) <= 128
}

func validID(id string) bool {
	u, err := idgen.Parse(id)
	return err == nil && u.Version() == 7 && u.String() == id
}

// Validate 校验来源和固定投影，原始二进制来源必须独占订阅。
func (s *Subscription) Validate() error {
	if !validName(s.DisplayName) || !s.Retention.Valid() || s.Schema < 1 ||
		len(s.Sources) == 0 || len(s.Sources) > 64 || len(s.Fields) > 64 {
		return ErrInvalid
	}
	seen := make(map[Source]bool, len(s.Sources))
	raw := s.Sources[0].Kind == "RAW"
	for _, source := range s.Sources {
		if !source.valid() || seen[source] || raw != (source.Kind == "RAW") {
			return ErrInvalid.WithMetadata("field", "sources")
		}
		seen[source] = true
	}
	if raw != (len(s.Fields) == 0) {
		return ErrInvalid.WithMetadata("field", "projection")
	}
	fields := make(map[string]bool, len(s.Fields))
	for _, f := range s.Fields {
		if !f.valid() || fields[f.OutputName] {
			return ErrInvalid.WithMetadata("field", "projection")
		}
		fields[f.OutputName] = true
	}
	return nil
}

func (s Source) valid() bool {
	if s.Kind == "ALARM" && s.Product == "" {
		return s.TopicClass == ""
	}
	if !validID(s.Product) {
		return false
	}
	switch s.Kind {
	case "PROPERTY", "EVENT", "STATUS", "COMMAND", "ALARM":
		return s.TopicClass == ""
	case "RAW":
		return topic.ValidatePath(s.TopicClass) == nil
	default:
		return false
	}
}

// Permissions 返回消费与发布均须核对的完整权限并集，不能用组成员资格替代源读权限。
func (s *Subscription) Permissions(operation string) []string {
	out := []string{operation}
	for _, source := range s.Sources {
		if source.Product != "" {
			out = append(out, "device:device:read", "product:thingModel:read")
		}
		switch source.Kind {
		case "PROPERTY":
			out = append(out, "data:property:read")
		case "EVENT":
			out = append(out, "data:eventLog:read")
		case "STATUS":
			out = append(out, "data:statusLog:read")
		case "COMMAND":
			out = append(out, "command:command:read")
		case "ALARM":
			out = append(out, "alarm:alarm:read")
			if source.Product == "" {
				out = append(out, "alarm:security:read")
			}
		case "RAW":
			out = append(out, "data:messageLog:read", "product:topicClass:read")
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// Accept 在加密前按最终字节复核来源与封闭字段集，不修改投影或隐式转换数值。
func (s *Subscription) Accept(source Source, mediaType string, payload []byte) error {
	if len(payload) == 0 || len(payload) > MaxPayload || !slices.Contains(s.Sources, source) {
		return ErrInvalid
	}
	if source.Kind == "RAW" && mediaType == "application/octet-stream" {
		return nil
	}
	if source.Kind == "RAW" || mediaType != "application/json" {
		return ErrInvalid
	}
	return s.jsonFields(payload)
}

func (s *Subscription) jsonFields(payload []byte) error {
	var values map[string]jsontext.Value
	if err := json.Unmarshal(payload, &values); err != nil || values == nil {
		return ErrInvalid
	}
	for _, field := range s.Fields {
		v, present := values[field.OutputName]
		if !present && field.SkipMissing {
			continue
		}
		if !present || !field.accepts(v) {
			return ErrInvalid
		}
		delete(values, field.OutputName)
	}
	if len(values) > 0 {
		return ErrInvalid
	}
	return nil
}

func (f Field) valid() bool {
	if !identifier(f.OutputName) || len(f.OutputName) > 64 || f.SourcePath == "" || len(f.SourcePath) > 128 ||
		reserved(f.OutputName) || utf8.RuneCountInString(f.Unit) > 32 {
		return false
	}
	for part := range strings.SplitSeq(f.SourcePath, ".") {
		if !identifier(part) || reserved(part) {
			return false
		}
	}
	if f.Precision != nil && (f.Type != "DOUBLE" || *f.Precision < 0 || *f.Precision > 15) {
		return false
	}
	return slices.Contains([]string{"STRING", "BOOL", "INT64", "DOUBLE"}, f.Type)
}

func identifier(s string) bool {
	for i, c := range s {
		if c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return s != ""
}

func reserved(name string) bool {
	switch strings.ReplaceAll(strings.ToLower(name), "_", "") {
	case "tenantid", "deviceid", "productid", "appid", "messageid", "mid", "actionid", "rootmid", "causationmid",
		"eventtime", "publishtime", "signature", "password", "secret", "accesskey", "authorization",
		"token", "credential", "credentials", "accesskeyref", "accesstoken", "refreshtoken", "receipt",
		"grantref", "grantid", "principalid", "targetid", "executionid", "bindingid", "dispatchid",
		"payloadcipher", "payloaddigest", "inputmid", "hop", "tenantepoch", "accessticket", "receipttoken",
		"traceparent", "baggage", "header", "headers", "context", "cookie", "privatekey", "connectionstring":
		return true
	default:
		return false
	}
}

func (f Field) accepts(v jsontext.Value) bool {
	switch f.Type {
	case "STRING":
		return v.Kind() == '"'
	case "BOOL":
		return v.Kind() == 't' || v.Kind() == 'f'
	case "INT64":
		_, err := strconv.ParseInt(string(v), 10, 64)
		return err == nil && v.Kind() == '0'
	case "DOUBLE":
		if v.Kind() != '0' {
			return false
		}
		n, err := strconv.ParseFloat(string(v), 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			return false
		}
		return f.Precision == nil || decimals(string(v)) <= int(*f.Precision)
	default:
		return false
	}
}

// 不先舍入到浮点再判断精度，避免超出契约的尾数因舍入而丢失。
func decimals(raw string) int {
	base, exp, _ := strings.Cut(strings.ToLower(raw), "e")
	integer, fraction, _ := strings.Cut(base, ".")
	if strings.Trim(integer+fraction, "-0") == "" {
		return 0
	}
	power := 0
	if exp != "" {
		parsed, err := strconv.ParseInt(exp, 10, 32)
		if err != nil {
			return math.MaxInt
		}
		power = int(parsed)
	}
	significant := strings.TrimRight(integer+fraction, "0")
	return max(0, len(significant)-len(integer)-power)
}

// Defaults 仅供新组选择默认窗口和租期。
func (g *Group) Defaults() {
	g.Lease = cmp.Or(g.Lease, 30*time.Second)
	g.Window = cmp.Or(g.Window, 32)
}

// Validate 拒绝非法应用、窗口收缩越界或无明确起点的消费组。
func (g *Group) Validate() error {
	if !validName(g.DisplayName) || (g.Start != "EARLIEST" && g.Start != "LATEST") ||
		g.Lease < 10*time.Second || g.Lease > 120*time.Second || g.Lease%time.Microsecond != 0 ||
		g.Window < 1 || g.Window > MaxWindow || g.Issued-g.Committed > int64(g.Window) ||
		len(g.Apps) < 1 || len(g.Apps) > 16 {
		return ErrInvalid
	}
	return validateApps(g.Apps)
}

func validateApps(apps []string) error {
	slices.Sort(apps)
	for i, app := range apps {
		if !validID(app) || (i > 0 && apps[i-1] == app) {
			return ErrInvalid
		}
	}
	return nil
}
