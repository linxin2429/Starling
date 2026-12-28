package service

import (
	"context"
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

func draft(def *rulev1.RuleDefinition) (catalog.Draft, error) {
	if def == nil {
		return catalog.Draft{}, nil
	}
	d, err := engine.Definition(def)
	if err != nil {
		return catalog.Draft{}, errorx.InvalidField("definition", "规则定义或成员不合法")
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(def)
	if err != nil {
		return catalog.Draft{}, errorx.InvalidField("definition", "规则草稿无法编码")
	}
	return catalog.Draft{Raw: raw, Definition: d}, nil
}

func definition(d catalog.Draft) (*rulev1.RuleDefinition, error) {
	if len(d.Raw) == 0 {
		return nil, nil
	}
	msg := new(rulev1.RuleDefinition)
	if err := proto.Unmarshal(d.Raw, msg); err != nil {
		return nil, catalog.ErrIncomplete
	}
	return msg, nil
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
		Kind: rulev1.Rule_Kind(rulev1.Rule_Kind_value["KIND_"+r.Kind]), Definition: def,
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
	d, err := draft(r.GetDefinition())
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
	if r.GetKind() != 0 && r.GetKind() != msg.Kind {
		return nil, errorx.InvalidField("kind", "规则类别不可更改")
	}
	paths, err := patch(msg, r, in.GetUpdateMask(), "display_name", "description", "definition", "scripts")
	if err != nil {
		return nil, err
	}
	d, err := draft(msg.Definition)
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
