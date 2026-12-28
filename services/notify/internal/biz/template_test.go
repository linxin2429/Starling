package biz

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func renderDefinition() Definition {
	return Definition{DisplayName: "告警模板", Category: CategoryAlarm, DefaultLocale: "zh-cn", Variables: []Variable{
		{
			Key: "count", Type: "INTEGER", Minimum: 1, Maximum: 99, Required: true,
			Sources: []string{SourceAlarm},
		},
		{
			Key: "event", Type: "ENUM", Choices: []string{"OPEN", "CLOSED"},
			Default: &Value{Key: "event", Type: "ENUM", Text: "OPEN"},
		},
		{Key: "time", Type: "TIME"},
		{Key: "alarm_id", Type: "ID", MaxBytes: 36},
	}, Localizations: []Localization{
		{Locale: "zh-CN", Variants: map[dispatch.Channel]Variant{
			Inbox: {
				Title: "告警 {{event}}", Body: "共 {{count}} 个：{{time}} {{alarm_id}}",
				Summary: "汇总 {{member_count}} 条",
			},
			dispatch.AliSMS: {ProviderTemplateID: "release_01", Parameters: []string{"event", "count"}},
		}},
		{Locale: "en", Variants: map[dispatch.Channel]Variant{
			Inbox: {
				Title: "Update", Body: "{{count}} alarms",
				Summary: "{{member_count}} notifications",
			},
			dispatch.SMTP: {Title: "Status", Body: "{{event}}"},
		}},
		{Locale: "en-gb", Variants: map[dispatch.Channel]Variant{dispatch.WeCom: {Body: "{{event}}"}}},
	}}
}

func TestTemplateLanguagesAndBinding(t *testing.T) {
	d := renderDefinition()
	external, err := CompileTemplate(&d)
	require.NoError(t, err)
	require.True(t, external)
	require.Equal(t, "zh-CN", d.DefaultLocale)
	clock := time.Date(2026, 12, 31, 23, 55, 12, 0, time.UTC)
	sample := Sample{Source: SourceAlarm, Channel: Inbox, Zone: "Asia/Shanghai", Variables: []Value{
		{Key: "count", Type: "INTEGER", Integer: 17},
		{Key: "time", Type: "TIME", Time: clock},
		{Key: "alarm_id", Type: "ID", Text: "a_123"},
	}}
	for _, tc := range []struct {
		locale, route, chosen, text string
		channel                     dispatch.Channel
		count                       int
	}{
		{"", "", "zh-CN", "共 17 个：2027-01-01T07:55:12+08:00 a_123", Inbox, 0},
		{"en-GB", "", "en", "17 alarms", Inbox, 0},
		{"en-GB", "zh-CN", "en-GB", "Open", dispatch.WeCom, 0},
		{"fr", "en", "en", "Open", dispatch.SMTP, 0},
		{"fr-CA", "fr", "zh-CN", "汇总 50 条", Inbox, 50},
	} {
		input := sample
		input.Locale, input.RouteLocale, input.Channel, input.MemberCount = tc.locale,
			tc.route, tc.channel, tc.count
		rendered, err := Render(&d, input)
		require.NoError(t, err)
		require.Equal(t, tc.chosen, rendered.Locale)
		require.Equal(t, tc.text, rendered.Content.Text)
		require.Empty(t, rendered.Missing)
	}
	sample.Channel = dispatch.AliSMS
	out, err := Render(&d, sample)
	require.NoError(t, err)
	require.Equal(t, "release_01", out.Content.TemplateID)
	require.Equal(t, []dispatch.Parameter{{Name: "event", Value: "开启"}, {
		Name:  "count",
		Value: "17",
	}}, out.Content.Parameters)
	require.Greater(t, out.Content.SMSUnits, 1)
	sample.Variables = nil
	out, err = Render(&d, sample)
	require.NoError(t, err)
	require.Equal(t, []string{"count"}, out.Missing)
	require.Empty(t, out.Content.TemplateID)
}

func TestRenderRejectsInvalidParameters(t *testing.T) {
	d := renderDefinition()
	_, err := CompileTemplate(&d)
	require.NoError(t, err)
	count := Value{Key: "count", Type: "INTEGER", Integer: 1}
	for i, s := range []Sample{
		{Channel: Inbox, Locale: "en_US"},
		{Channel: Inbox, RouteLocale: "und"},
		{Channel: dispatch.AliVoice},
		{Channel: Inbox, Zone: "planet/mars"},
		{Channel: Inbox, Source: SourceRule},
		{Channel: Inbox, Variables: []Value{count, count}},
		{Channel: Inbox, Variables: []Value{{Key: "private"}}},
		{Channel: Inbox, Variables: []Value{{Key: "count", Type: "INTEGER", Integer: 100}}},
		{Channel: Inbox, Variables: []Value{{Key: "count", Type: "ID", Text: "1"}}},
		{Channel: Inbox, Variables: []Value{{Key: "event", Type: "ENUM", Text: "UNKNOWN"}}},
		{Channel: Inbox, Variables: []Value{{Key: "alarm_id", Type: "ID", Text: "../secrets"}}},
		{Channel: Inbox, Variables: []Value{{Key: "time", Type: "TIME"}}},
		{Channel: Inbox, Variables: []Value{count}, MemberCount: 51},
		{Channel: dispatch.AliSMS, Variables: []Value{count}, MemberCount: 2},
	} {
		_, err := Render(&d, s)
		require.Error(t, err, "case %d", i)
	}
}

func TestCompileRejectsUnapprovedTemplates(t *testing.T) {
	for i, alter := range []func(*Definition){
		func(d *Definition) { d.Category = "OTHER" },
		func(d *Definition) { d.DefaultLocale = "invalidtag" },
		func(d *Definition) { d.DefaultLocale = "de" },
		func(d *Definition) { d.Localizations[0].Locale = "en" },
		func(d *Definition) { d.Localizations[1].Variants = nil },
		func(d *Definition) { d.Variables = append(d.Variables, d.Variables[0]) },
		func(d *Definition) { d.Variables = make([]Variable, 17) },
		func(d *Definition) { d.Variables[0].Key = "device_name" },
		func(d *Definition) { d.Variables[0].Maximum = 1_000_001 },
		func(d *Definition) { d.Variables[1].Required = true },
		func(d *Definition) { d.Variables[1].Choices = nil },
		func(d *Definition) { d.Variables[1].Choices = []string{"OPEN", "OPEN"} },
		func(d *Definition) { d.Variables[1].Default.Text = "OTHER" },
		func(d *Definition) { d.Localizations[0].Variants[Inbox] = Variant{Title: "X\nX", Body: "OK"} },
		func(d *Definition) {
			d.Localizations[0].Variants[Inbox] = Variant{ProviderTemplateID: "other", Body: "OK"}
		},
		func(d *Definition) { d.Localizations[0].Variants[Inbox] = Variant{Summary: "{{time}}", Body: "OK"} },
		func(d *Definition) {
			d.Localizations[0].Variants[Inbox] = Variant{Body: strings.Repeat("{{count}}", 65)}
		},
		func(d *Definition) {
			d.Localizations[0].Variants[Inbox] = Variant{Body: strings.Repeat("x", 8170) + "{{alarm_id}}"}
		},
		func(d *Definition) { d.Localizations[0].Variants[dispatch.AliSMS] = Variant{Body: "x"} },
		func(d *Definition) {
			d.Localizations[0].Variants[dispatch.AliSMS] = Variant{
				ProviderTemplateID: "x",
				Parameters:         []string{"secret"},
			}
		},
		func(d *Definition) {
			d.Localizations[1].Variants[dispatch.DingTalk] = Variant{Body: strings.Repeat("a", 4097)}
		},
		func(d *Definition) { d.Localizations[0].Variants[Inbox] = Variant{Body: strings.Repeat("x", 1<<16)} },
	} {
		d := renderDefinition()
		alter(&d)
		_, err := CompileTemplate(&d)
		require.Error(t, err, "case %d", i)
	}
}

func TestTemplateSyntax(t *testing.T) {
	values := map[string]string{"key": "{{other}}", "other": "secret"}
	out, err := expand("{{{{literal}}}} {{key}}", values, "body", 128, new(4))
	require.NoError(t, err)
	require.Equal(t, "{{literal}} {{other}}", out)
	for _, raw := range []string{
		"{", "}", "{{key}", "{{KEY}}", "{{a.b}}", "{{call()}}", "{{}", "{{unapproved}}",
		"@ALL", "@everyone", "WWW.foo", "[点我](foo)", "\r", "\x00", "\xff", "<tag>", "https://example.test",
	} {
		_, err = expand(raw, values, "body", 128, new(2))
		require.Error(t, err, "input %q", raw)
	}
	_, err = expand("{{key}}", map[string]string{"key": "@all"}, "body", 128, new(2))
	require.Error(t, err)
}

func FuzzTemplateExpansion(f *testing.F) {
	for _, v := range []string{"{{count}}", "{{{{}}}}", "{{bad.key}}", "{{count}}@all", "\xff", "告警"} {
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, input string) {
		remaining := 64
		out, err := expand(input, map[string]string{"count": "123"}, "body", 8192, &remaining)
		if err == nil && (len(out) > 8192 || !utf8.ValidString(out) || remaining < 0 ||
			!validateText(out, false)) {
			t.Fatal("通过校验的输出违反模板约束")
		}
	})
}

func TestLocalizedVariantsRemainWhole(t *testing.T) {
	d := renderDefinition()
	d.Localizations[1].Variants[Inbox] = Variant{Title: "Status {{event}}", Body: "{{event}} {{count}}"}
	_, err := CompileTemplate(&d)
	require.NoError(t, err)
	for _, tc := range []struct {
		preferred, chosen, title, body string
		count                          int
	}{
		{"en-AU", "en", "Status Closed", "Closed 3", 1},
		{"fr-FR", "zh-CN", "告警 关闭", "共 3 个： ", 0},
		{"en-AU", "zh-CN", "", "汇总 4 条", 4},
	} {
		out, err := Render(&d, Sample{
			Channel: Inbox, Locale: tc.preferred, MemberCount: tc.count,
			Variables: []Value{
				{Key: "event", Type: "ENUM", Text: "CLOSED"}, {Key: "count", Type: "INTEGER", Integer: 3},
			},
		})
		require.NoError(t, err)
		require.Equal(t, tc.chosen, out.Locale)
		require.Equal(t, tc.title, out.Content.Title)
		require.Equal(t, tc.body, out.Content.Text)
	}
	require.Equal(t, "已确认", eventLabel("zh-CN", "ACKNOWLEDGED"))
	require.Equal(t, "RECOVERY", eventLabel("de-DE", "RECOVERY"))
	require.Equal(t, "DOOR_OPEN", eventLabel("en-GB", "DOOR_OPEN"))
}
