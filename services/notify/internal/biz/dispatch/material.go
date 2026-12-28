package dispatch

import (
	"bytes"
	"encoding/json/v2"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"
)

// Material 是单次许可的短时材料。正文只用于 SEND；QUERY 仅带已发记录的精确定位依据。
type Material struct {
	TenantID, AttemptID, DispatchID    string
	Operation                          Operation
	Channel                            Channel
	PolicyRevision, CredentialRevision int64
	StartBefore, Deadline              time.Time
	Host                               string
	Port                               int
	Endpoint                           Endpoint `json:",omitzero"`
	Content                            Content  `json:",omitzero"`
	Lookup                             QueryKey `json:",omitzero"`
	SignedReceipt                      bool     `json:",omitzero"`
	TargetKey                          []byte
}

// QueryKey 固定原物理尝试及最少查询参数。Webhook 仅使用 ID、摘要与签收地址。
type QueryKey struct {
	AttemptID     string
	StartedAt     time.Time
	ProviderRef   string `json:",omitempty"`
	Destination   string `json:",omitempty"`
	TemplateID    string `json:",omitempty"`
	RequestDigest string `json:",omitempty"`
}

// Result 是单次出口观测。未知不会被当作明确的否定结论。
type Result string

// 受理与送达分离。探测通过不具有业务投递语义。
const (
	NotSent   Result = "NOT_SENT"
	Rejected  Result = "REJECTED"
	Accepted  Result = "ACCEPTED"
	Delivered Result = "DELIVERED"
	Failed    Result = "FAILED"
	Pending   Result = "PENDING"
	Unknown   Result = "UNKNOWN"
	Connected Result = "CONNECTED"
)

// Evidence 是按一次尝试复核的受限原始证据。除有限枚举及摘要外，均不能明文持久化。
type Evidence struct {
	Kind              string    `json:",omitempty"`
	Reason            string    `json:",omitempty"`
	ProviderRef       string    `json:",omitempty"`
	RetryAfterSeconds int       `json:",omitzero"`
	ReceiptSignature  string    `json:",omitempty"`
	ReceiptBody       []byte    `json:",omitempty"`
	ProviderTime      time.Time `json:",omitzero"`
	TargetKey         []byte    `json:",omitempty"`
}

// Observation 是执行槽在协议层获得并固定的结果。只有重报可以重复使用同一观测。
type Observation struct {
	Result                Result
	StartedAt, ObservedAt time.Time
	Evidence              Evidence
}

// Encode 输出稳定的内部字节。任何错误不回显原始内容。
func Encode(v any) ([]byte, error) {
	p, err := json.Marshal(v, json.Deterministic(true))
	if err != nil || len(p) > 65536 {
		return nil, invalid("派发材料编码不合规")
	}
	return p, nil
}

// Decode 拒绝重复字段、尾随字节、未知字段及错误类型，避免未审计的字段影响执行。
func Decode(raw []byte, v any) error {
	if len(raw) == 0 || len(raw) > 65536 || json.Unmarshal(raw, v, json.RejectUnknownMembers(true)) != nil {
		return invalid("派发材料格式不合规")
	}
	return nil
}

func validID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil() && id.String() == s
}

// Check 校验一次待入库工作，禁止由业务入口直接创建 QUERY。
func (j Job) Check() error {
	if !validID(j.TenantID) || !validID(j.ChannelID) || !validID(j.DispatchID) || !validID(j.ObjectID) {
		return invalid("派发业务标识不合规")
	}
	if j.ChannelRevision < 1 || j.PolicyRevision < 1 || j.MemberCount < 1 || j.MemberCount > 50 ||
		j.DueAt.IsZero() || !j.DueAt.Before(j.ExpiresAt) {
		return invalid("派发修订、成员或起发区间不合规")
	}
	if err := j.Endpoint.Validate(j.Channel); err != nil {
		return err
	}
	if j.isSendOrProbe() {
		return j.Content.check(j.Channel, j.Operation)
	}
	return invalid("不支持的派发用途")
}

func (j Job) isSendOrProbe() bool {
	switch j.Purpose {
	case "PROBE":
		return j.Operation == Probe
	case "BUSINESS", "SEND_TEST":
		return j.Operation == Send
	case "VERIFY":
		return j.Operation == Send && (j.Channel == SMTP || j.Channel == AliSMS || j.Channel == TencentSMS)
	default:
		return false
	}
}

func (c Content) empty() bool {
	return c.Destination == "" && c.Title == "" && c.Text == "" && c.TemplateID == "" && len(c.Parameters) == 0 &&
		c.SMSUnits == 0 && c.Category == "" && c.Event == "" && c.Severity == 0 && c.Count == 0 && c.OccurredAt.IsZero()
}

func (c Content) check(kind Channel, op Operation) error {
	if op != Send {
		if !c.empty() {
			return invalid("只读操作不能携带投递内容")
		}
		return nil
	}
	if len(c.Title) > 256 || strings.ContainsAny(c.Title, "\r\n\x00") || !utf8.ValidString(c.Title) ||
		len(c.Text) > 8192 || !utf8.ValidString(c.Text) || strings.ContainsRune(c.Text, 0) {
		return invalid("标题或正文不合规")
	}
	switch kind {
	case AliSMS, TencentSMS, AliVoice, SMTP:
		addr, err := NormalizeAddress(kind, c.Destination)
		if err != nil || addr != c.Destination {
			return invalid("收件地址未规范化")
		}
		if kind != SMTP {
			return c.checkTemplate(kind)
		}
	case DingTalk, Feishu, WeCom, Webhook:
		if c.Destination != "" {
			return invalid("端点不能再指定接收人")
		}
	}
	return c.checkText(kind)
}

func (c Content) checkText(kind Channel) error {
	if c.Text == "" || strings.Contains(strings.ToLower(c.Text), "@all") || strings.ContainsAny(c.Text, "<>") {
		return invalid("正文缺失或包含提醒标记")
	}
	if kind == WeCom && len(c.Text) > 2048 {
		return invalid("企业微信正文超过 2048 字节")
	}
	if kind == Webhook && (c.Count < 1 || c.Severity < 0 || c.Severity > 5 ||
		!matches(`^[A-Z][A-Z0-9_]{0,31}$`, c.Category) || !matches(`^[A-Z][A-Z0-9_]{0,31}$`, c.Event) ||
		c.OccurredAt.IsZero()) {
		return invalid("Webhook 投递字段缺失或超限")
	}
	return nil
}

func (c Content) checkTemplate(kind Channel) error {
	if !matches(`^[a-zA-Z0-9_-]{1,128}$`, c.TemplateID) || len(c.Parameters) > 16 {
		return invalid("厂商模板编号或变量数量不正确")
	}
	if kind != AliVoice && (c.SMSUnits < 1 || c.SMSUnits > 1000) {
		return invalid("短信预扣单位不合规")
	}
	names := make(map[string]bool, len(c.Parameters))
	for _, v := range c.Parameters {
		if names[v.Name] || !matches(`^[a-z][a-z0-9_]{0,31}$`, v.Name) || !scalar(v.Value, 512) {
			return invalid("厂商模板参数不合规")
		}
		names[v.Name] = true
	}
	return nil
}

// Project 根据操作构造最少材料，原始发送凭据、查证材料和响应验签密钥保持隔离。
func (m *Material) Project(e Endpoint, content Content, q QueryKey) {
	m.Host, m.Port = m.Channel.Address(e)
	m.SignedReceipt = m.Channel == Webhook && e.QueryURL != ""
	m.Endpoint, m.Content, m.Lookup = Endpoint{}, Content{}, QueryKey{}
	switch m.Operation {
	case Send:
		m.Content = content
		e.ReceiptKey = nil
		e.QueryURL = ""
		m.Endpoint = e
	case Query:
		m.Lookup = q
		m.Endpoint = m.Channel.queryCredential(e)
	case Probe:
		m.SignedReceipt = false
	}
}

func (c Channel) queryCredential(e Endpoint) Endpoint {
	switch c {
	case AliVoice, AliSMS:
		return Endpoint{AccessKeyID: e.AccessKeyID, AccessKeySecret: e.AccessKeySecret}
	case TencentSMS:
		return Endpoint{SDKAppID: e.SDKAppID, SecretID: e.SecretID, SecretKey: e.SecretKey, Region: e.Region}
	case Webhook:
		return Endpoint{QueryURL: e.QueryURL, SigningKey: e.SigningKey}
	default:
		return Endpoint{}
	}
}

func (m Material) validQuery() bool {
	q := m.Lookup
	e := m.Endpoint
	if !e.singleProtocol(m.Channel) || e.AccountID != "" || e.Caller != "" || e.SignName != "" || e.URL != "" {
		return false
	}
	if !validID(q.AttemptID) || q.StartedAt.IsZero() || m.Deadline.After(q.StartedAt.Add(72*time.Hour)) {
		return false
	}
	if m.Channel == Webhook {
		return m.validWebhookQuery()
	}
	return m.validProviderQuery()
}

func (m Material) validWebhookQuery() bool {
	q := m.Lookup
	host, ok := webhookURL(m.Endpoint.QueryURL)
	return m.SignedReceipt && ok && host == m.Host && len(m.Endpoint.SigningKey) >= 32 &&
		matches(`^[0-9a-f]{64}$`, q.RequestDigest) && q.Destination == "" && q.ProviderRef == "" && q.TemplateID == ""
}

func (m Material) validProviderQuery() bool {
	q := m.Lookup
	addr, err := NormalizeAddress(m.Channel, q.Destination)
	if err != nil || addr != q.Destination || !scalar(q.ProviderRef, 256) {
		return false
	}
	switch m.Channel {
	case AliSMS, AliVoice:
		return scalar(m.Endpoint.AccessKeyID, 128) && scalar(m.Endpoint.AccessKeySecret, 256) &&
			(m.Channel == AliVoice || scalar(q.TemplateID, 128))
	case TencentSMS:
		return scalar(m.Endpoint.SecretID, 128) && scalar(m.Endpoint.SecretKey, 256) &&
			scalar(m.Endpoint.SDKAppID, 32) && scalar(m.Endpoint.Region, 32)
	default:
		return false
	}
}

func (m Material) validProbe(host string, port int) bool {
	if !m.Endpoint.empty() || m.SignedReceipt {
		return false
	}
	return port != 0 && m.Port == port && (m.Channel == SMTP || m.Channel == Webhook || host == m.Host)
}

func (m Material) validEndpoint() bool {
	host, port := m.Channel.Address(m.Endpoint)
	if m.Operation != Query && m.Lookup != (QueryKey{}) {
		return false
	}
	if m.Operation == Probe {
		return m.validProbe(host, port)
	}
	if m.Operation == Query && m.Channel == Webhook {
		host, _ = webhookURL(m.Endpoint.QueryURL)
	}
	if host == "" || m.Host != host || m.Port != port || len(m.Endpoint.ReceiptKey) != 0 {
		return false
	}
	switch m.Operation {
	case Query:
		return m.validQuery()
	case Send:
		return m.Endpoint.Validate(m.Channel) == nil && m.Endpoint.QueryURL == ""
	default:
		return false
	}
}

// Check 复核传入出口的材料、截止时间和原尝试绑定，在任何 DNS 操作之前调用。
func (m Material) Check(now time.Time) error {
	if !validID(m.TenantID) || !validID(m.DispatchID) || !validID(m.AttemptID) || len(m.TargetKey) != 32 {
		return invalid("派发标识不合规")
	}
	if !now.Before(m.StartBefore) || m.StartBefore.After(m.Deadline) || m.StartBefore.After(now.Add(time.Second)) ||
		m.PolicyRevision < 1 || m.CredentialRevision < 1 {
		return invalid("派发许可过期或无效")
	}
	if !m.validEndpoint() || !domain(m.Host) {
		return invalid("派发端点与操作不匹配")
	}
	return m.Content.check(m.Channel, m.Operation)
}

// Matches 核对证据和当前尝试绑定，禁止跨尝试或缺少目标身份证明的结果。
func (m Material) Matches(e Evidence) bool {
	return len(m.TargetKey) == 32 && bytes.Equal(e.TargetKey, m.TargetKey)
}
