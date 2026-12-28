package service

import (
	"context"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/service/engine"
)

func value(v ruleengine.Value) *rulev1.RuleValue {
	out := new(rulev1.RuleValue)
	switch v.Type {
	case ruleengine.Int:
		out.Value = &rulev1.RuleValue_IntValue{IntValue: v.Int}
	case ruleengine.Double:
		out.Value = &rulev1.RuleValue_DoubleValue{DoubleValue: v.Double}
	case ruleengine.Bool:
		out.Value = &rulev1.RuleValue_BoolValue{BoolValue: v.Bool}
	case ruleengine.Text:
		out.Value = &rulev1.RuleValue_TextValue{TextValue: v.Text}
	case ruleengine.Enum:
		out.Value = &rulev1.RuleValue_EnumValue{EnumValue: v.Int}
	case ruleengine.Date:
		out.Value = &rulev1.RuleValue_DateTime{DateTime: stamp(time.UnixMilli(v.Int))}
	case ruleengine.Duration:
		out.Value = &rulev1.RuleValue_DurationValue{
			DurationValue: durationpb.New(time.Duration(v.Int) * time.Millisecond),
		}
	case ruleengine.Resource:
		out.Value = &rulev1.RuleValue_ResourceValue{ResourceValue: v.Text}
	default:
		return nil
	}
	return out
}

func parameters(values map[string]ruleengine.Value) []*rulev1.RuleParameterValue {
	return convert(slices.Sorted(maps.Keys(values)), func(k string) *rulev1.RuleParameterValue {
		return &rulev1.RuleParameterValue{Key: k, Value: value(values[k])}
	})
}

func namedIDs(names []string, collection string) ([]string, error) {
	ids := make([]string, len(names))
	for i, v := range names {
		id, err := root(v, collection)
		if err != nil {
			return nil, errorx.InvalidField(collection, "资源名非法")
		}
		ids[i] = id
	}
	return ids, nil
}

func selector(in *rulev1.RuleBinding) (catalog.Selector, error) {
	out := catalog.Selector{
		All:       in.GetAllDevices(),
		Apps:      slices.Clone(in.GetAppIds()),
		Overrides: map[string]map[string]ruleengine.Value{},
	}
	for _, app := range out.Apps {
		if !validID(app) {
			return out, errorx.InvalidField("app_ids", "应用标识非法")
		}
	}
	var err error
	if in.GetProduct() != "" {
		if out.ProductID, err = root(in.GetProduct(), "products"); err != nil {
			return out, err
		}
	}
	if out.Devices, err = namedIDs(in.GetDevices(), "devices"); err != nil {
		return out, err
	}
	if out.Groups, err = namedIDs(in.GetGroups(), "deviceGroups"); err != nil {
		return out, err
	}
	out.Values, err = engine.Parameters(in.GetParameters())
	if err != nil {
		return out, errorx.InvalidField("parameters", "参数有重复或类型错误")
	}
	for _, o := range in.GetOverrides() {
		id, err := root(o.GetDevice(), "devices")
		if err != nil {
			return out, err
		}
		if _, ok := out.Overrides[id]; ok {
			return out, errorx.InvalidField("overrides", "设备例外重复")
		}
		params, err := engine.Parameters(o.GetParameters())
		if err != nil || len(params) == 0 {
			return out, errorx.InvalidField("overrides", "设备例外为空、重复或类型不匹配")
		}
		out.Overrides[id] = params
	}
	return out, nil
}

func binding(b catalog.Binding) *rulev1.RuleBinding {
	sel := b.Selector
	out := &rulev1.RuleBinding{
		Name: bindingName(b.RuleID, b.ID), DisplayName: b.DisplayName, Product: resource("products", sel.ProductID),
		Devices: convert(sel.Devices, func(id string) string { return "devices/" + id }),
		Groups:  convert(sel.Groups, func(id string) string { return "deviceGroups/" + id }),
		AppIds:  sel.Apps, Parameters: parameters(sel.Values), AllDevices: sel.All,
		Revision: b.Revision, Enabled: b.Enabled, ActiveRevision: b.ActiveRevision,
		Etag: aip.Etag(b.Revision), CreateTime: stamp(b.CreatedAt), UpdateTime: stamp(b.UpdatedAt),
	}
	for _, id := range slices.Sorted(maps.Keys(sel.Overrides)) {
		out.Overrides = append(
			out.Overrides,
			&rulev1.RuleOverride{Device: "devices/" + id, Parameters: parameters(sel.Overrides[id])},
		)
	}
	return out
}

func (s *Service) saveBinding(
	ctx context.Context,
	ch catalog.Change,
	rule, id string,
	in *rulev1.RuleBinding,
) (*rulev1.RuleBinding, error) {
	sel, err := selector(in)
	if err != nil {
		return nil, err
	}
	b, err := s.Catalog.SaveBinding(ctx, ch, catalog.Binding{
		Stamp: catalog.Stamp{ID: id}, DisplayName: in.GetDisplayName(), RuleID: rule, Selector: sel,
	})
	if err != nil {
		return nil, err
	}
	return binding(b), nil
}

// CreateRuleBinding 添加尚未发布的选择器和稀疏参数覆盖。
func (s *Service) CreateRuleBinding(
	ctx context.Context,
	in *rulev1.CreateRuleBindingRequest,
) (*rulev1.RuleBinding, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	rule, err := root(in.GetParent(), "rules")
	if err != nil {
		return nil, err
	}
	return s.saveBinding(ctx, ch, rule, "", in.GetRuleBinding())
}

// GetRuleBinding 同时返回草稿与活动修订。
func (s *Service) GetRuleBinding(ctx context.Context, in *rulev1.GetRuleBindingRequest) (*rulev1.RuleBinding, error) {
	q, err := s.lookup(ctx, in.GetName(), "bindings")
	if err != nil {
		return nil, err
	}
	b, err := s.Catalog.GetBinding(ctx, q.Actor, q.RuleID, q.ID)
	if err != nil {
		return nil, err
	}
	return binding(b), nil
}

// ListRuleBindings 按当前权限范围分页。
func (s *Service) ListRuleBindings(
	ctx context.Context,
	in *rulev1.ListRuleBindingsRequest,
) (*rulev1.ListRuleBindingsResponse, error) {
	page, err := loadList(ctx, s, in, s.Catalog.Bindings, "display_name", "enabled")
	if err != nil {
		return nil, err
	}
	return &rulev1.ListRuleBindingsResponse{
		RuleBindings: convert(page.rows, binding), NextPageToken: page.next, TotalSize: page.total,
	}, nil
}

// UpdateRuleBinding 整体替换选择器的指定字段，不修改活动修订。
func (s *Service) UpdateRuleBinding(
	ctx context.Context,
	in *rulev1.UpdateRuleBindingRequest,
) (*rulev1.RuleBinding, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	r := in.GetRuleBinding()
	rule, id, err := child(r.GetName(), "rules", "bindings")
	if err != nil {
		return nil, err
	}
	ch.Expected, err = aip.ExpectedRevision(ctx, r.GetEtag())
	if err != nil {
		return nil, err
	}
	b, err := s.Catalog.GetBinding(ctx, ch.Actor, rule, id)
	if err != nil {
		return nil, err
	}
	msg := binding(b)
	_, err = patch(
		msg,
		r,
		in.GetUpdateMask(),
		"display_name",
		"product",
		"devices",
		"groups",
		"app_ids",
		"parameters",
		"overrides",
		"all_devices",
	)
	if err != nil {
		return nil, err
	}
	return s.saveBinding(ctx, ch, rule, id, msg)
}

// DeleteRuleBinding 核对规则、绑定和待删除修订。
func (s *Service) DeleteRuleBinding(ctx context.Context, in *rulev1.DeleteRuleBindingRequest) (*emptypb.Empty, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	rule, id, err := child(in.GetName(), "rules", "bindings")
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, s.Catalog.DeleteBinding(ctx, ch, rule, id)
}
