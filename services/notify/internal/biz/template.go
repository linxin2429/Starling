package biz

import (
	"encoding/json/v2"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/language"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Variable 是受允许业务类型限制的参数声明。
type Variable struct {
	Key, Type        string
	Required         bool
	Minimum, Maximum int64
	MaxBytes         int32
	Choices, Sources []string
	Default          *Value
}

// Value 是已核实业务请求中的一项变量或管理预览样例。
type Value struct {
	Key, Type, Text string
	Integer         int64
	Time            time.Time
}

// Localization 保存同一语言中每种渠道的完整变体。
type Localization struct {
	Locale   string
	Variants map[dispatch.Channel]Variant
}

// Variant 仅接受文本及厂商已审批的参数位置，不提供模板执行环境。
type Variant struct {
	Title, Body, Summary, ProviderTemplateID string
	Parameters                               []string
}

// Sample 是预览和正式渲染使用的同一份参数。
type Sample struct {
	Source, Locale, RouteLocale, Zone string
	Channel                           dispatch.Channel
	Variables                         []Value
	MemberCount                       int
}

// Rendered 只含所选语言和渠道的必要数据，缺少必填值时仅提供变量名。
type Rendered struct {
	Locale  string
	Missing []string
	Content dispatch.Content
}

var (
	variableName = regexp.MustCompile("^[a-z][a-z0-9_]{0,31}$")
	enumName     = regexp.MustCompile("^[A-Z][A-Z0-9_]{0,31}$")
	businessID   = regexp.MustCompile("^[A-Za-z0-9_-]{1,128}$")
)

func templateError(key, reason string) error {
	return errorx.InvalidArgument("NOTIFY_TEMPLATE_INVALID", "通知模板不符合约束").
		WithMetadata("field."+key, reason)
}

func canonicalLocale(raw string) (string, error) {
	if raw == "" || len(raw) > 63 || strings.Contains(raw, "_") {
		return "", templateError("locale", "需要 BCP 47 标签")
	}
	tag, err := language.Parse(raw)
	if err != nil || tag == language.Und {
		return "", templateError("locale", "语言标签无效")
	}
	return tag.String(), nil
}

func languages(preferred, route, fallback string) ([]string, error) {
	order := make([]string, 0, 4)
	if preferred != "" {
		full, err := canonicalLocale(preferred)
		if err != nil {
			return nil, err
		}
		base, _, _ := strings.Cut(full, "-")
		order = append(order, full, base)
	}
	for _, raw := range []string{route, fallback} {
		if raw != "" {
			tag, err := canonicalLocale(raw)
			if err != nil {
				return nil, err
			}
			order = append(order, tag)
		}
	}
	return slices.Compact(order), nil
}

func validateText(s string, title bool) bool {
	if !utf8.ValidString(s) || strings.ContainsAny(s, "\x00\r<>") || title && strings.ContainsRune(s, '\n') {
		return false
	}
	lower := strings.ToLower(s)
	for _, mark := range []string{"@all", "@everyone", "@所有人", "@全体成员", "://", "](", "www."} {
		if strings.Contains(lower, mark) {
			return false
		}
	}
	return true
}

// expand 对原模板做一次扫描，替换结果绝不作为模板重新解析。
func expand(raw string, values map[string]string, slot string, maxBytes int, remaining *int) (string, error) {
	if len(raw) > maxBytes || !validateText(raw, slot == "title") {
		return "", templateError(slot, "不是允许的纯文本或超出字节限制")
	}
	var b strings.Builder
	for pos := 0; pos < len(raw); {
		tail := raw[pos:]
		switch {
		case strings.HasPrefix(tail, "{{{{"), strings.HasPrefix(tail, "}}}}"):
			b.WriteString(tail[:2])
			pos += 4
		case strings.HasPrefix(tail, "{{"):
			key, _, ok := strings.Cut(tail[2:], "}}")
			value, found := values[key]
			if !ok || !variableName.MatchString(key) || !found || *remaining <= 0 {
				return "", templateError(slot, fmt.Sprintf("占位符 %d 无效或超过限制", utf8.
					RuneCountInString(raw[:pos])))
			}
			*remaining--
			b.WriteString(value)
			pos += len(key) + 4
		case tail[0] == '{' || tail[0] == '}':
			return "", templateError(slot, fmt.Sprintf("孤立分隔符 %d", utf8.RuneCountInString(raw[:pos])))
		default:
			b.WriteByte(tail[0])
			pos++
		}
	}
	if b.Len() > maxBytes || !validateText(b.String(), slot == "title") {
		return "", templateError(slot, "展开后超限或包含禁止内容")
	}
	return b.String(), nil
}

func (v Variable) maxSize() (int, error) {
	switch v.Key {
	case "event", "event_type":
		return v.maxEnum()
	case "severity", "level", "count":
		limit := int64(5)
		if v.Key == "count" {
			limit = 1_000_000
		}
		if v.Type == "INTEGER" && v.Minimum > 0 && v.Maximum >= v.Minimum && v.Maximum <= limit {
			return len(strconv.FormatInt(v.Maximum, 10)), nil
		}
	case "occurred_at", "occur_time", "time":
		if v.Type == "TIME" {
			return 35, nil
		}
	case "business_id", "alarm_id", "rule_id", "event_id":
		if v.Type == "ID" && v.MaxBytes > 0 && v.MaxBytes <= 128 {
			return int(v.MaxBytes), nil
		}
	}
	return 0, templateError("variables", "变量名、类型或范围不在批准范围")
}

func (v Variable) maxEnum() (int, error) {
	if v.Type == "ENUM" && len(v.Choices) > 0 && len(v.Choices) <= 32 {
		seen := make(map[string]bool, len(v.Choices))
		for _, choice := range v.Choices {
			if seen[choice] || !enumName.MatchString(choice) {
				return 0, templateError(v.Key, "非法或重复的枚举")
			}
			seen[choice] = true
		}
		return 32, nil
	}
	return 0, templateError(v.Key, "枚举选项数量超限")
}

func (v Variable) format(x Value, loc *time.Location) (string, error) {
	if v.Type != x.Type || v.Key != x.Key {
		return "", templateError(v.Key, "参数类型不符")
	}
	switch x.Type {
	case "INTEGER":
		if x.Integer >= v.Minimum && x.Integer <= v.Maximum {
			return strconv.FormatInt(x.Integer, 10), nil
		}
	case "ENUM":
		if enumName.MatchString(x.Text) && slices.Contains(v.Choices, x.Text) {
			return x.Text, nil
		}
	case "ID":
		if len(x.Text) <= int(v.MaxBytes) && businessID.MatchString(x.Text) {
			return x.Text, nil
		}
	case "TIME":
		if !x.Time.IsZero() {
			return x.Time.In(loc).Format(time.RFC3339Nano), nil
		}
	}
	return "", templateError(v.Key, "参数超出批准范围")
}

func compileVariables(vars []Variable) (map[string]string, error) {
	if len(vars) > 16 {
		return nil, templateError("variables", "参数超过 16 项")
	}
	values := make(map[string]string, len(vars))
	for _, v := range vars {
		n, err := v.maxSize()
		if err != nil {
			return nil, err
		}
		if _, ok := values[v.Key]; ok || v.Required && v.Default != nil {
			return nil, templateError(v.Key, "变量重复或必填项不允许默认值")
		}
		if v.Default != nil {
			if _, err := v.format(*v.Default, time.UTC); err != nil {
				return nil, err
			}
		}
		values[v.Key] = strings.Repeat("x", n)
	}
	return values, nil
}

func (s Sample) bind(vars []Variable) (values map[string]string, missing []string, err error) {
	loc, err := location(s.Zone)
	if err != nil {
		return nil, nil, err
	}
	byKey := make(map[string]Value, len(s.Variables))
	for _, x := range s.Variables {
		if _, ok := byKey[x.Key]; ok {
			return nil, nil, templateError("variables", "重复参数")
		}
		byKey[x.Key] = x
	}
	values = make(map[string]string, len(vars))
	for _, v := range vars {
		if s.Source != "" && len(v.Sources) > 0 && !slices.Contains(v.Sources, s.Source) {
			return nil, nil, templateError(v.Key, "来源不匹配")
		}
		x, ok := byKey[v.Key]
		delete(byKey, v.Key)
		if !ok {
			if v.Required {
				missing = append(missing, v.Key)
				continue
			}
			if v.Default == nil {
				values[v.Key] = ""
				continue
			}
			x = *v.Default
		}
		values[v.Key], err = v.format(x, loc)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(byKey) > 0 {
		return nil, nil, templateError("variables", "存在未批准参数")
	}
	return values, missing, nil
}

func cloud(ch dispatch.Channel) bool {
	return ch == dispatch.AliSMS || ch == dispatch.TencentSMS || ch == dispatch.AliVoice
}

func bodyLimit(ch dispatch.Channel) int {
	switch ch {
	case dispatch.WeCom:
		return 2048
	case dispatch.DingTalk, dispatch.Feishu:
		return 4096
	default:
		return 8192
	}
}

func (v Variant) render(ch dispatch.Channel, values map[string]string, count int,
	remain *int,
) (dispatch.Content, error) {
	var c dispatch.Content
	if cloud(ch) {
		return v.providerContent(values, count, remain)
	}
	if v.ProviderTemplateID != "" || len(v.Parameters) > 0 || v.Body == "" {
		return c, templateError("body", "需要纯文本正文")
	}
	var err error
	if count > 1 {
		if v.Summary == "" || count > 50 {
			return c, templateError("summary", "无合适的摘要变体")
		}
		only := map[string]string{"member_count": strconv.Itoa(count)}
		c.Text, err = expand(v.Summary, only, "summary", bodyLimit(ch), remain)
		return c, err
	}
	c.Title, err = expand(v.Title, values, "title", 256, remain)
	if err != nil {
		return c, err
	}
	c.Text, err = expand(v.Body, values, "body", bodyLimit(ch), remain)
	return c, err
}

func (v Variant) providerContent(values map[string]string, count int, remain *int) (dispatch.Content, error) {
	var c dispatch.Content
	if count > 1 || !businessID.MatchString(v.ProviderTemplateID) || v.Title != "" || v.Body != "" {
		return c, templateError("provider_template_id", "只接受核准模板和参数列表")
	}
	c.TemplateID = v.ProviderTemplateID
	c.Parameters = make([]dispatch.Parameter, 0, len(v.Parameters))
	seen := make(map[string]bool, len(v.Parameters))
	for _, k := range v.Parameters {
		input, ok := values[k]
		if !ok || *remain <= 0 || seen[k] {
			return c, templateError("parameters", "非法参数位置")
		}
		seen[k] = true
		*remain--
		c.Parameters = append(c.Parameters, dispatch.Parameter{Name: k, Value: input})
	}
	// 固定厂商模板单条最多按 70 个字，参数展开可能跨多段，向上取整预扣。
	c.SMSUnits = 1
	for _, p := range c.Parameters {
		c.SMSUnits += (utf8.RuneCountInString(p.Value) + 66) / 67
	}
	return c, nil
}

// CompileTemplate 验证全部语言、变量和上界，返回是否含有需要双人审批的外发内容。
func CompileTemplate(d *Definition) (bool, error) {
	if !d.validVariants() {
		return false, templateError("localizations", "模板分类或语言变体数无效")
	}
	def, err := canonicalLocale(d.DefaultLocale)
	if err != nil {
		return false, err
	}
	d.DefaultLocale = def
	values, err := compileVariables(d.Variables)
	if err != nil {
		return false, err
	}
	seen := make(map[string]bool, len(d.Localizations))
	var external bool
	remaining := 64
	for i, l := range d.Localizations {
		tag, err := canonicalLocale(l.Locale)
		if err != nil || seen[tag] || len(l.Variants) == 0 {
			return false, templateError("localizations", "语言无效、重复或没有渠道内容")
		}
		d.Localizations[i].Locale = tag
		seen[tag] = true
		for ch, v := range l.Variants {
			if err := v.check(ch, values, &remaining); err != nil {
				return false, fmt.Errorf("%s: %w", tag, err)
			}
			external = external || ch != Inbox
		}
	}
	if !seen[def] {
		return false, templateError("default_locale", "默认语言必须有对应变体")
	}
	return external, nil
}

func (v Variant) check(ch dispatch.Channel, values map[string]string, remaining *int) error {
	if _, err := v.render(ch, values, 0, remaining); err != nil {
		return err
	}
	if v.Summary != "" {
		if _, err := v.render(ch, values, 50, remaining); err != nil {
			return err
		}
	}
	return nil
}

func (d *Definition) selectVariant(s Sample) (string, Variant, error) {
	order, err := languages(s.Locale, s.RouteLocale, d.DefaultLocale)
	if err != nil {
		return "", Variant{}, err
	}
	for _, tag := range order {
		for _, l := range d.Localizations {
			if v, ok := l.Variants[s.Channel]; ok && l.Locale == tag && (s.MemberCount <= 1 ||
				v.Summary != "") {
				return tag, v, nil
			}
		}
	}
	return "", Variant{}, templateError("localizations", "没有适用的语言及渠道")
}

// Render 按用户完整标签、主语言、路由、模板默认值的顺序选择整份变体。
func Render(d *Definition, s Sample) (Rendered, error) {
	var out Rendered
	locale, v, err := d.selectVariant(s)
	if err != nil {
		return out, err
	}
	values, missing, err := s.bind(d.Variables)
	if err != nil {
		return out, err
	}
	out.Locale = locale
	out.Missing = missing
	if len(missing) > 0 {
		return out, nil
	}
	for _, variable := range d.Variables {
		if variable.Type == "ENUM" {
			values[variable.Key] = eventLabel(locale, values[variable.Key])
		}
	}
	out.Content, err = v.render(s.Channel, values, s.MemberCount, new(64))
	return out, err
}

func validCategory(category string) bool {
	return category == CategoryAlarm || category == CategoryRule || category == CategorySecurity
}

func (d *Definition) validVariants() bool {
	if len(d.Localizations) == 0 || len(d.Localizations) > 8 || !validCategory(d.Category) {
		return false
	}
	body, err := json.Marshal(d.Localizations)
	return err == nil && len(body) <= 64<<10
}

// eventLabel 仅在受控变量完成类型与枚举检查后调用。数字和业务编号不翻译。
// 使用最终选定变体的语言，未配置译文的枚举沿用经过模板审批的稳定代码。
func eventLabel(locale, code string) string {
	base, _, _ := strings.Cut(locale, "-")
	for _, entry := range [...]struct{ code, en, zh string }{
		{"OPEN", "Open", "开启"},
		{"CLOSED", "Closed", "关闭"},
		{"TRIGGER", "Triggered", "触发"},
		{"ESCALATE", "Escalated", "升级"},
		{"RECOVERY", "Recovered", "恢复"},
		{"ONLINE", "Online", "上线"},
		{"OFFLINE", "Offline", "离线"},
		{"RAISE", "Raised", "告警触发"},
		{"CLEAR", "Cleared", "告警解除"},
		{"ACKNOWLEDGED", "Acknowledged", "已确认"},
		{"RULE", "Rule", "规则"},
		{"ALARM", "Alarm", "告警"},
		{"SECURITY", "Security", "安全告警"},
	} {
		if entry.code != code {
			continue
		}
		switch base {
		case "en":
			return entry.en
		case "zh":
			return entry.zh
		default:
			return code
		}
	}
	return code
}
