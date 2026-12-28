package biz

import (
	"cmp"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func channelGroup(ch dispatch.Channel) string {
	switch ch {
	case dispatch.AliSMS, dispatch.TencentSMS:
		return "sms"
	case dispatch.SMTP:
		return "email"
	case dispatch.AliVoice:
		return "voice"
	default:
		return strings.ToLower(string(ch))
	}
}

func addressType(ch dispatch.Channel) string {
	switch ch {
	case dispatch.SMTP:
		return "EMAIL"
	case dispatch.AliSMS, dispatch.TencentSMS, dispatch.AliVoice:
		return "PHONE"
	default:
		return ""
	}
}

func endpointOnly(ch dispatch.Channel) bool {
	return ch != Inbox && addressType(ch) == ""
}

func (r *Resource) channel() error {
	d := &r.Definition
	if d.RateLimit < 0 || d.RateLimit > 100 || (d.ChannelType != Inbox && d.RateLimit > 5) {
		return errorx.InvalidField("rate_limit", "超过平台单渠道上限")
	}
	if d.ChannelType == Inbox {
		if d.Verification || !emptyEndpoint(d.Endpoint) {
			return errorx.InvalidField("endpoint", "站内信不接受外部端点或验证用途")
		}
		r.Approval.DeliveryCapable = true
		return nil
	}
	if d.Verification && d.ChannelType != dispatch.SMTP && channelGroup(d.ChannelType) != "sms" {
		return errorx.InvalidField("verification", "验证只使用邮件或短信")
	}
	if err := d.Endpoint.Validate(d.ChannelType); err != nil {
		return err
	}
	if err := d.providerTemplates(); err != nil {
		return err
	}
	r.Approval.External = true
	r.Approval.EndpointHint, _ = d.ChannelType.Address(d.Endpoint)
	r.Approval.DeliveryCapable = d.ChannelType.DeliveryCapable(d.Endpoint)
	if d.RequireReceipt && !r.Approval.DeliveryCapable {
		return ErrReceipt
	}
	return nil
}

func emptyEndpoint(e dispatch.Endpoint) bool {
	if len(e.SigningKey) != 0 || len(e.ReceiptKey) != 0 {
		return false
	}
	e.SigningKey = nil
	e.ReceiptKey = nil
	return reflect.ValueOf(e).IsZero()
}

func (d *Definition) contact(now time.Time) error {
	if len(d.Consent.Categories) == 0 || len(d.Consent.Channels) == 0 || !d.Consent.ExpiresAt.After(now) {
		return errorx.InvalidField("consent", "同意范围为空或已过期")
	}
	for _, category := range d.Consent.Categories {
		if !validCategory(category) {
			return errorx.InvalidField("consent.categories", "不支持的业务分类")
		}
	}
	for _, ch := range d.Consent.Channels {
		value, err := dispatch.NormalizeAddress(ch, d.Address)
		if err != nil {
			return errorx.InvalidField("address", "值与渠道不匹配")
		}
		d.Address = value
	}
	tag, err := canonicalLocale(cmp.Or(d.Locale, "zh-CN"))
	if err != nil {
		return err
	}
	d.Locale = tag
	return d.Availability.validate()
}

func validSources(category string, sources []string) bool {
	if !validCategory(category) || len(sources) == 0 {
		return false
	}
	for _, s := range sources {
		if s != SourceRule && s != SourceAlarm || s == SourceAlarm && category == CategoryRule {
			return false
		}
	}
	return true
}

func (d *Definition) route() error {
	if !validSources(d.Category, d.Sources) {
		return errorx.InvalidField("sources", "分类与来源不匹配")
	}
	if len(d.Bindings) == 0 || len(d.Bindings) > 8 {
		return ErrSelector
	}
	if err := d.validateBindings(); err != nil {
		return err
	}
	return d.routeLimits()
}

func (d *Definition) validateBindings() error {
	size, onCall := 0, 0
	for _, b := range d.Bindings {
		if len(b.Selectors) == 0 || b.Channel.Version < 1 || b.Template.Version < 1 {
			return ErrSelector
		}
		size += len(b.Selectors)
		for _, selector := range b.Selectors {
			if selector.Kind == OnCall {
				onCall++
			}
		}
	}
	if size > 64 || onCall > 4 {
		return ErrSelector
	}
	return nil
}

func (d *Definition) routeLimits() error {
	d.MaxAge = cmp.Or(d.MaxAge, time.Hour)
	if d.MaxAge < time.Minute || d.MaxAge > 24*time.Hour {
		return errorx.InvalidField("max_age", "超出 1 分钟至 24 小时范围")
	}
	if w := d.MergeWindow; w != 0 && (w < 5*time.Second || w > 5*time.Minute || w%time.Second != 0) {
		return errorx.InvalidField("merge_window", "只支持 5 至 300 整秒")
	}
	tag, err := canonicalLocale(d.DefaultLocale)
	if err != nil {
		return err
	}
	d.DefaultLocale = tag
	return d.Availability.validate()
}

func (d *Definition) announcement(now time.Time) error {
	if d.AllUsers == (len(d.Audience) > 0) || len(d.Audience) > 64 {
		return ErrSelector
	}
	for _, sel := range d.Audience {
		if sel.Kind != User && sel.Kind != Role && sel.Kind != Department {
			return ErrSelector
		}
	}
	if err := d.announcementTexts(); err != nil {
		return err
	}
	return d.announcementPeriod(now)
}

func (d *Definition) announcementTexts() error {
	if len(d.Texts) == 0 || len(d.Texts) > 8 {
		return templateError("localizations", "缺少公告或语言过多")
	}
	seen := make(map[string]bool, len(d.Texts))
	for i, t := range d.Texts {
		tag, err := canonicalLocale(t.Locale)
		if err != nil || seen[tag] || !validAnnouncementText(t) {
			return templateError("localizations", "公告语言重复或内容不合规")
		}
		d.Texts[i].Locale = tag
		seen[tag] = true
	}
	return nil
}

func (d *Definition) announcementPeriod(now time.Time) error {
	start := d.StartAt
	if start.IsZero() {
		start = now
	}
	if !start.Before(d.EndAt) || !now.Before(d.EndAt) || d.EndAt.Sub(start) > 90*24*time.Hour {
		return errorx.InvalidField("end_time", "公告有效期不超过 90 天")
	}
	return nil
}

func validAnnouncementText(t AnnouncementText) bool {
	return t.Title != "" && len(t.Title) <= 256 && validateText(t.Title, true) &&
		t.Body != "" && len(t.Body) <= 8192 && validateText(t.Body, false)
}

func (r *Resource) validate(now time.Time) error {
	d := &r.Definition
	d.DisplayName = strings.TrimSpace(d.DisplayName)
	if d.DisplayName == "" || !utf8.ValidString(d.DisplayName) || len(d.DisplayName) > 128 ||
		strings.ContainsFunc(d.DisplayName, unicode.IsControl) {
		return errorx.InvalidField("display_name", "显示名不合规")
	}
	switch r.Kind {
	case Channel:
		return r.channel()
	case Contact:
		r.Approval.External = true
		if err := d.contact(now); err != nil {
			return err
		}
		r.Approval.AddressHint = maskAddress(d.Address)
		return nil
	case Template:
		external, err := CompileTemplate(d)
		if err != nil {
			return err
		}
		r.Approval.External = external
		return nil
	case Route:
		return d.route()
	case Announcement:
		r.Approval.External = true
		return d.announcement(now)
	default:
		return ErrNotFound
	}
}

func (r *Resource) dualApproval() bool {
	return r.Kind == Announcement || r.Kind == Contact || r.Approval.External
}

func allowedSelector(sel Selector, ch dispatch.Channel, only bool) bool {
	if sel.Descendants && sel.Kind != Department {
		return false
	}
	if endpointOnly(ch) {
		return only && sel.Kind == Endpoint
	}
	if sel.ID == uuid.Nil {
		return false
	}
	switch sel.Kind {
	case Role, User, Department, OnCall:
		return true
	case External:
		return ch != Inbox && sel.Version > 0
	default:
		return false
	}
}

func (d *Definition) consents(category string, ch dispatch.Channel, at time.Time) bool {
	return d.Consent.ExpiresAt.After(at) && slices.Contains(d.Consent.Categories, category) &&
		slices.Contains(d.Consent.Channels, ch)
}

func (d *Definition) providerTemplates() error {
	if d.Verification && channelGroup(d.ChannelType) == "sms" && !businessID.MatchString(d.VerificationTemplate) {
		return templateError("verification_template", "需要已核准的短信验证模板")
	}
	if d.TestTemplate != "" && (!cloud(d.ChannelType) || !businessID.MatchString(d.TestTemplate)) {
		return templateError("test_template", "无效的厂商测试模板")
	}
	return nil
}

func maskAddress(s string) string {
	if _, host, ok := strings.Cut(s, "@"); ok {
		return "***@" + host
	}
	if len(s) > 4 {
		return "***" + s[len(s)-4:]
	}
	return "***"
}
