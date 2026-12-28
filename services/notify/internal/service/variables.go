package service

import (
	"strings"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
)

func value(v *eventv1.NotificationVariable) (biz.Value, error) {
	x := biz.Value{Key: v.GetKey()}
	switch t := v.GetValue().(type) {
	case *eventv1.NotificationVariable_EnumValue:
		x.Type, x.Text = "ENUM", t.EnumValue
	case *eventv1.NotificationVariable_IdValue:
		x.Type, x.Text = "ID", t.IdValue
	case *eventv1.NotificationVariable_IntegerValue:
		x.Type, x.Integer = "INTEGER", t.IntegerValue
	case *eventv1.NotificationVariable_TimeValue:
		if err := t.TimeValue.CheckValid(); err != nil {
			return x, errorx.InvalidField("time_value", "时间无效")
		}
		x.Type, x.Time = "TIME", t.TimeValue.AsTime()
	default:
		return x, errorx.InvalidField("value", "变量值缺少类型")
	}
	return x, nil
}

func valueView(v *biz.Value) *eventv1.NotificationVariable {
	if v == nil {
		return nil
	}
	out := &eventv1.NotificationVariable{Key: v.Key}
	switch v.Type {
	case "ENUM":
		out.Value = &eventv1.NotificationVariable_EnumValue{EnumValue: v.Text}
	case "ID":
		out.Value = &eventv1.NotificationVariable_IdValue{IdValue: v.Text}
	case "INTEGER":
		out.Value = &eventv1.NotificationVariable_IntegerValue{IntegerValue: v.Integer}
	case "TIME":
		out.Value = &eventv1.NotificationVariable_TimeValue{TimeValue: mapping.Timestamp(v.Time)}
	}
	return out
}

func variable(v *v1.Variable) (biz.Variable, error) {
	x := biz.Variable{
		Key: v.GetKey(), Type: strings.TrimPrefix(v.GetType().String(), "VARIABLE_TYPE_"),
		Required: v.GetRequired(), Minimum: v.GetMinimum(), Maximum: v.GetMaximum(), MaxBytes: v.GetMaxBytes(),
		Choices: v.GetChoices(), Sources: convert(v.GetSources(), source),
	}
	if v.GetDefaultValue() != nil {
		val, err := value(v.GetDefaultValue())
		if err != nil {
			return x, err
		}
		x.Default = &val
	}
	return x, nil
}

func variableView(v biz.Variable) *v1.Variable {
	return &v1.Variable{
		Key: v.Key, Type: v1.VariableType(v1.VariableType_value["VARIABLE_TYPE_"+v.Type]),
		Required: v.Required, Minimum: v.Minimum, Maximum: v.Maximum, Choices: v.Choices, MaxBytes: v.MaxBytes,
		DefaultValue: valueView(v.Default), Sources: convert(v.Sources, sourceType),
	}
}

func localization(v *v1.Localization) biz.Localization {
	out := biz.Localization{Locale: v.GetLocale(), Variants: make(map[dispatch.Channel]biz.Variant)}
	for ch, t := range map[dispatch.Channel]*v1.TextVariant{
		biz.Inbox: v.GetInbox(), dispatch.SMTP: v.GetSmtp(), dispatch.AliSMS: v.GetAliSms(),
		dispatch.TencentSMS: v.GetTencentSms(), dispatch.AliVoice: v.GetAliVoice(),
		dispatch.DingTalk: v.GetDingtalk(), dispatch.Feishu: v.GetFeishu(), dispatch.WeCom: v.GetWecom(),
		dispatch.Webhook: v.GetWebhook(),
	} {
		if t == nil {
			continue
		}
		out.Variants[ch] = biz.Variant{
			Title: t.GetTitle(), Body: t.GetBody(), Summary: t.GetSummary(),
			ProviderTemplateID: t.GetProviderTemplateId(), Parameters: t.GetParameters(),
		}
	}
	return out
}

func localizationView(v biz.Localization) *v1.Localization {
	item := func(ch dispatch.Channel) *v1.TextVariant {
		t, ok := v.Variants[ch]
		if !ok {
			return nil
		}
		return &v1.TextVariant{
			Title: t.Title, Body: t.Body, Summary: t.Summary,
			ProviderTemplateId: t.ProviderTemplateID, Parameters: t.Parameters,
		}
	}
	return &v1.Localization{
		Locale: v.Locale, Inbox: item(biz.Inbox), Smtp: item(dispatch.SMTP), AliSms: item(dispatch.AliSMS),
		TencentSms: item(dispatch.TencentSMS), AliVoice: item(dispatch.AliVoice),
		Dingtalk: item(dispatch.DingTalk),
		Feishu:   item(dispatch.Feishu), Wecom: item(dispatch.WeCom), Webhook: item(dispatch.Webhook),
	}
}

func readTemplate(v *v1.Template) (biz.Definition, error) {
	vars, err := parseList(v.GetVariables(), variable)
	if err != nil {
		return biz.Definition{}, err
	}
	return biz.Definition{
		DisplayName: v.GetDisplayName(), Category: category(v.GetCategory()),
		DefaultLocale: v.GetDefaultLocale(), Variables: vars, Localizations: convert(v.
				GetLocalizations(), localization),
	}, nil
}

func templateView(r *biz.Resource) *v1.Template {
	d := &r.Definition
	return &v1.Template{
		Name: nameOf(r.Kind, r.ID), DisplayName: d.DisplayName, Category: categoryType(d.Category),
		DefaultLocale: d.DefaultLocale,
		Variables:     convert(d.Variables, variableView), Localizations: convert(d.Localizations,
			localizationView),
		State: status(r.State), CandidateDigest: r.Digest, Revision: r.Version,
		CreateTime: mapping.Timestamp(r.CreatedAt), UpdateTime: mapping.Timestamp(r.UpdatedAt),
		Etag: aip.Etag(r.Sequence),
	}
}
