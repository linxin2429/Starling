package service

import (
	"context"
	"encoding/hex"
	"maps"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/service/engine"
)

func ruleName(id string) string          { return resource("rules", id) }
func bindingName(rule, id string) string { return resource(ruleName(rule)+"/bindings", id) }
func versionName(rule, id string) string { return resource(ruleName(rule)+"/versions", id) }
func releaseName(rule, id string) string { return resource(ruleName(rule)+"/releases", id) }

func patch(dst, src proto.Message, mask *fieldmaskpb.FieldMask, allowed ...string) ([]string, error) {
	paths, err := aip.ResolveMask(mask, src, allowed...)
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, errorx.InvalidField("update_mask", "至少更新一个字段")
	}
	d, v := dst.ProtoReflect(), src.ProtoReflect()
	for _, path := range paths {
		if !slices.Contains(allowed, path) {
			return nil, errorx.InvalidField("update_mask", "每个字段必须整体更新")
		}
		field := d.Descriptor().Fields().ByName(protoreflect.Name(path))
		if field == nil {
			return nil, errorx.InvalidField("update_mask", "没有该字段")
		}
		if v.Has(field) {
			d.Set(field, v.Get(field))
		} else {
			d.Clear(field)
		}
	}
	return paths, nil
}

func draft(r *rulev1.Rule) (catalog.Draft, error) {
	var d catalog.Draft
	var msg proto.Message
	var err error
	field := "definition"
	switch {
	case r.GetDefinition() != nil && r.GetAdvancedDefinition() != nil:
		return catalog.Draft{}, errorx.InvalidField("advanced_definition", "同一草稿只能指定一种规则定义")
	case r.GetAdvancedDefinition() != nil:
		field, msg = "advanced_definition", r.AdvancedDefinition
		d.Definition, err = engine.AdvancedDefinition(r.AdvancedDefinition)
		d.RequiredCapabilities = slices.Clone(r.AdvancedDefinition.RequiredCapabilities)
	case r.GetDefinition() != nil:
		msg = r.Definition
		d.Definition, err = engine.Definition(r.Definition)
	default:
		return catalog.Draft{}, nil
	}
	if err != nil {
		return catalog.Draft{}, errorx.InvalidField(field, "规则定义或成员不合法")
	}
	d.Raw, err = proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return catalog.Draft{}, errorx.InvalidField(field, "规则草稿无法编码")
	}
	return d, nil
}

type wireGraph struct {
	legacy   *rulev1.RuleDefinition
	advanced *rulev1.AdvancedRuleDefinition
	digest   string
}

func definition(d catalog.Draft) (wireGraph, error) {
	if d.Definition.FormatVersion == 2 {
		v := new(rulev1.AdvancedRuleDefinition)
		if err := proto.Unmarshal(d.Raw, v); err != nil ||
			!slices.Equal(v.RequiredCapabilities, d.RequiredCapabilities) {
			return wireGraph{}, catalog.ErrIncomplete
		}
		if _, err := engine.AdvancedDefinition(v); err != nil {
			return wireGraph{}, catalog.ErrIncomplete
		}
		digest := ruleengine.CapabilityDigest(d.RequiredCapabilities)
		return wireGraph{advanced: v, digest: hex.EncodeToString(digest[:])}, nil
	}
	if len(d.RequiredCapabilities) != 0 || d.Definition.FormatVersion < 0 || d.Definition.FormatVersion > 1 {
		return wireGraph{}, catalog.ErrIncomplete
	}
	if len(d.Raw) == 0 {
		return wireGraph{}, nil
	}
	v := new(rulev1.RuleDefinition)
	if err := proto.Unmarshal(d.Raw, v); err != nil || v.FormatVersion != 1 || d.Definition.FormatVersion != 1 {
		return wireGraph{}, catalog.ErrIncomplete
	}
	return wireGraph{legacy: v}, nil
}

func scripts(in []*rulev1.RuleScriptSource) []catalog.Script {
	return convert(in, func(s *rulev1.RuleScriptSource) catalog.Script {
		return catalog.Script{NodeID: s.GetNodeId(), Source: s.GetSource()}
	})
}

func ruleMessage(r catalog.Rule, err error) (*rulev1.Rule, error) {
	if err != nil {
		return nil, err
	}
	def, err := definition(r.Draft)
	if err != nil {
		return nil, err
	}
	out := &rulev1.Rule{
		Name: ruleName(r.ID), DisplayName: r.DisplayName, Description: r.Description, Revision: r.Revision,
		Kind: rulev1.Rule_Kind(rulev1.Rule_Kind_value["KIND_"+r.Kind]), Definition: def.legacy,
		AdvancedDefinition: def.advanced, CapabilityDigest: def.digest,
		ActiveRelease: releaseName(r.ID, r.ActiveRelease), PolicyId: r.Draft.Managed.PolicyID,
		CreateTime: stamp(r.CreatedAt), UpdateTime: stamp(r.UpdatedAt), Etag: aip.Etag(r.Revision),
		Diagnostics: engine.Diagnostics(r.Diagnostics[:min(50, len(r.Diagnostics))]),
	}
	for _, id := range slices.Sorted(maps.Keys(r.Draft.Scripts)) {
		out.Scripts = append(out.Scripts, &rulev1.RuleScriptSource{NodeId: id, SourceSha256: r.Draft.Scripts[id]})
	}
	return out, nil
}

// CreateRule 保存未生效的草稿，脚本源码在不同的密文行保管。
func (s *Service) CreateRule(ctx context.Context, in *rulev1.CreateRuleRequest) (*rulev1.Rule, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	r := in.GetRule()
	if len(in.ProtoReflect().GetUnknown()) != 0 || len(r.ProtoReflect().GetUnknown()) != 0 {
		return nil, errorx.InvalidField("rule", "无法识别规则字段")
	}
	d, err := draft(r)
	if err != nil {
		return nil, err
	}
	item := catalog.Rule{
		DisplayName: r.GetDisplayName(),
		Description: r.GetDescription(),
		Kind:        strings.TrimPrefix(r.GetKind().String(), "KIND_"),
		Draft:       d,
	}
	return ruleMessage(s.Catalog.SaveRule(ctx, ch, item, scripts(r.GetScripts())))
}

// GetRule 返回本租户内当前可见的草稿，不含脚本正文。
func (s *Service) GetRule(ctx context.Context, in *rulev1.GetRuleRequest) (*rulev1.Rule, error) {
	q, err := s.lookup(ctx, in.GetName(), "")
	if err != nil {
		return nil, err
	}
	return ruleMessage(s.Catalog.GetRule(ctx, q.Actor, q.ID))
}

func (s *Service) lookup(ctx context.Context, name, kind string) (catalog.Query, error) {
	a, err := s.actor(ctx)
	if err != nil {
		return catalog.Query{}, err
	}
	q := catalog.Query{Actor: a, Limit: 1}
	if kind == "" {
		q.ID, err = root(name, "rules")
	} else {
		q.RuleID, q.ID, err = child(name, "rules", kind)
	}
	return q, err
}

// ListRules 在服务端按当前设备权限裁剪后分页。
func (s *Service) ListRules(ctx context.Context, in *rulev1.ListRulesRequest) (*rulev1.ListRulesResponse, error) {
	page, err := loadList(ctx, s, in, s.Catalog.Rules, "display_name", "kind", "create_time")
	if err != nil {
		return nil, err
	}
	out := &rulev1.ListRulesResponse{NextPageToken: page.next, TotalSize: page.total}
	for rIndex := range page.rows {
		r := &page.rows[rIndex]
		msg, err := ruleMessage(*r, nil)
		if err != nil {
			return nil, err
		}
		out.Rules = append(out.Rules, msg)
	}
	return out, nil
}

func patchRule(
	current *rulev1.Rule, in *rulev1.UpdateRuleRequest, expected int64,
) ([]string, error) {
	r := in.GetRule()
	if len(in.ProtoReflect().GetUnknown()) != 0 || len(r.ProtoReflect().GetUnknown()) != 0 {
		return nil, errorx.InvalidField("rule", "无法识别规则字段")
	}
	if expected == 0 || expected != current.Revision {
		return nil, catalog.ErrConflict
	}
	if r.GetKind() != 0 && r.GetKind() != current.Kind {
		return nil, errorx.InvalidField("kind", "规则类别不可更改")
	}
	mask := in.GetUpdateMask()
	if current.AdvancedDefinition == nil && r.GetAdvancedDefinition() == nil {
		return patch(current, r, mask, "display_name", "description", "definition", "scripts")
	}
	if r.GetAdvancedDefinition() == nil || r.GetDefinition() != nil ||
		!slices.Contains(mask.GetPaths(), "advanced_definition") {
		return nil, errorx.InvalidField("advanced_definition", "升级和更新第二版规则须显式整体替换高级定义")
	}
	paths, err := patch(current, r, mask, "display_name", "description", "advanced_definition", "scripts")
	if err != nil {
		return nil, err
	}
	current.Definition = nil
	return paths, nil
}

// UpdateRule 按字段掩码整体替换图或脚本集合，保留未出现的其他字段。
func (s *Service) UpdateRule(ctx context.Context, in *rulev1.UpdateRuleRequest) (*rulev1.Rule, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	r := in.GetRule()
	id, err := root(r.GetName(), "rules")
	if err != nil {
		return nil, err
	}
	ch.Expected, err = aip.ExpectedRevision(ctx, r.GetEtag())
	if err != nil {
		return nil, err
	}
	current, err := s.Catalog.GetRule(ctx, ch.Actor, id)
	if err != nil {
		return nil, err
	}
	msg, err := ruleMessage(current, nil)
	if err != nil {
		return nil, err
	}
	paths, err := patchRule(msg, in, ch.Expected)
	if err != nil {
		return nil, err
	}
	d, err := draft(msg)
	if err != nil {
		return nil, err
	}
	var src []catalog.Script
	if slices.Contains(paths, "scripts") {
		src = scripts(msg.Scripts)
	} else {
		d.Scripts = current.Draft.Scripts
	}
	current.Draft, current.Description, current.DisplayName = d, msg.Description, msg.DisplayName
	return ruleMessage(s.Catalog.SaveRule(ctx, ch, current, src))
}

// DeleteRule 只删除没有生效版本和运行引用的草稿。
func (s *Service) DeleteRule(ctx context.Context, in *rulev1.DeleteRuleRequest) (*emptypb.Empty, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	id, err := root(in.GetName(), "rules")
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, s.Catalog.DeleteRule(ctx, ch, id)
}
