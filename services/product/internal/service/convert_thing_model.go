package service

import (
	"math"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// proto ↔ tsl.Model 的转换（设计第 5.5、16 节）：品类标准模板（T2）与物模型草稿、版本（T3）共用。
// 枚举取值两边一致，直接转换；结构规则不在这里判定（由 tsl.Validate 负责）。转换按 tsl 规范化的约定输出：
// 空的列表与空的可选 specs（没有任何约束的 int / float specs、两个标签都为空的 bool specs）为 nil，
// 使 ThingModelToTSL 的结果与「Marshal 后再 ParseCanonical」得到的模型相同，往返一致性由单测与 fuzz 守护。

// ThingModelToTSL 把 proto 物模型转换为 tsl.Model；pb 为 nil 时返回空模型。
func ThingModelToTSL(pb *productv1.ThingModel) *tsl.Model {
	m := &tsl.Model{
		Properties: propertiesToTSL(pb.GetProperties()),
		Events:     eventsToTSL(pb.GetEvents()),
		Services:   servicesToTSL(pb.GetServices()),
	}
	for _, mod := range pb.GetModules() {
		m.Modules = append(m.Modules, tsl.Module{
			Identifier: mod.GetIdentifier(), Name: mod.GetDisplayName(), Description: mod.GetDescription(),
			Properties: propertiesToTSL(mod.GetProperties()), Events: eventsToTSL(mod.GetEvents()),
			Services: servicesToTSL(mod.GetServices()),
		})
	}
	return m
}

func propertiesToTSL(in []*productv1.PropertyDefinition) []tsl.Property {
	if len(in) == 0 {
		return nil
	}
	out := make([]tsl.Property, len(in))
	for i, p := range in {
		out[i] = tsl.Property{
			Identifier: p.GetIdentifier(), Name: p.GetDisplayName(), Description: p.GetDescription(),
			AccessMode: tsl.AccessMode(p.GetAccessMode()), DataType: dataTypeToTSL(p.GetDataType()),
		}
	}
	return out
}

func eventsToTSL(in []*productv1.EventDefinition) []tsl.Event {
	if len(in) == 0 {
		return nil
	}
	out := make([]tsl.Event, len(in))
	for i, e := range in {
		out[i] = tsl.Event{
			Identifier: e.GetIdentifier(), Name: e.GetDisplayName(), Description: e.GetDescription(),
			Level: tsl.Level(e.GetLevel()), Outputs: fieldsToTSL(e.GetOutputs()),
		}
	}
	return out
}

func servicesToTSL(in []*productv1.ServiceDefinition) []tsl.Service {
	if len(in) == 0 {
		return nil
	}
	out := make([]tsl.Service, len(in))
	for i, s := range in {
		out[i] = tsl.Service{
			Identifier: s.GetIdentifier(), Name: s.GetDisplayName(), Description: s.GetDescription(),
			CallType: tsl.CallType(s.GetCallType()), Inputs: fieldsToTSL(s.GetInputs()),
			Outputs: fieldsToTSL(s.GetOutputs()),
		}
	}
	return out
}

func fieldsToTSL(in []*productv1.FieldDefinition) []tsl.Field {
	if len(in) == 0 {
		return nil
	}
	out := make([]tsl.Field, len(in))
	for i, f := range in {
		out[i] = tsl.Field{
			Identifier: f.GetIdentifier(), Name: f.GetDisplayName(), DataType: dataTypeToTSL(f.GetDataType()),
		}
	}
	return out
}

// dataTypeToTSL 转换数据类型：specs 按 oneof 的实际取值放入对应字段（与 type 是否匹配由 Validate 判定）。
func dataTypeToTSL(pb *productv1.DataType) tsl.DataType {
	dt := tsl.DataType{Type: tsl.Type(pb.GetType())}
	switch s := pb.GetSpecs().(type) {
	case *productv1.DataType_IntegerSpecs:
		dt.Int = intSpecsToTSL(s.IntegerSpecs)
	case *productv1.DataType_FloatSpecs:
		dt.Float = floatSpecsToTSL(s.FloatSpecs)
	case *productv1.DataType_BoolSpecs:
		if b := s.BoolSpecs; b.GetFalseLabel() != "" || b.GetTrueLabel() != "" {
			dt.Bool = &tsl.BoolSpecs{FalseLabel: b.GetFalseLabel(), TrueLabel: b.GetTrueLabel()}
		}
	case *productv1.DataType_EnumSpecs:
		dt.Enum = &tsl.EnumSpecs{}
		for _, it := range s.EnumSpecs.GetItems() {
			dt.Enum.Items = append(dt.Enum.Items, tsl.EnumItem{Value: it.GetValue(), Label: it.GetLabel()})
		}
	case *productv1.DataType_TextSpecs:
		dt.Text = &tsl.TextSpecs{MaxLength: int(s.TextSpecs.GetMaxLengthBytes())}
	case *productv1.DataType_StructSpecs:
		dt.Struct = &tsl.StructSpecs{Fields: fieldsToTSL(s.StructSpecs.GetFields())}
	case *productv1.DataType_ArraySpecs:
		dt.Array = &tsl.ArraySpecs{MaxSize: int(s.ArraySpecs.GetMaxSize()), Item: dataTypeToTSL(s.ArraySpecs.GetItem())}
	}
	return dt
}

// intSpecsToTSL 与 floatSpecsToTSL 读取 optional 字段的指针，进程内构造的 oneof 包装可能不含消息，先判空。
func intSpecsToTSL(s *productv1.IntegerSpecs) *tsl.IntSpecs {
	if s == nil {
		return nil
	}
	out := tsl.IntSpecs{Min: clonePtr(s.Min), Max: clonePtr(s.Max), Step: clonePtr(s.Step), Unit: s.GetUnit()}
	if out == (tsl.IntSpecs{}) {
		return nil
	}
	return &out
}

func floatSpecsToTSL(s *productv1.FloatSpecs) *tsl.FloatSpecs {
	if s == nil {
		return nil
	}
	out := tsl.FloatSpecs{Min: clonePtr(s.Min), Max: clonePtr(s.Max), Step: clonePtr(s.Step), Unit: s.GetUnit()}
	if out == (tsl.FloatSpecs{}) {
		return nil
	}
	return &out
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// ThingModelFromTSL 把 tsl.Model 转换为 proto 物模型。
func ThingModelFromTSL(m *tsl.Model) *productv1.ThingModel {
	out := &productv1.ThingModel{
		Properties: propertiesFromTSL(m.Properties),
		Events:     eventsFromTSL(m.Events),
		Services:   servicesFromTSL(m.Services),
	}
	for i := range m.Modules {
		mod := &m.Modules[i]
		out.Modules = append(out.Modules, &productv1.ModuleDefinition{
			Identifier: mod.Identifier, DisplayName: mod.Name, Description: mod.Description,
			Properties: propertiesFromTSL(mod.Properties), Events: eventsFromTSL(mod.Events),
			Services: servicesFromTSL(mod.Services),
		})
	}
	return out
}

func propertiesFromTSL(in []tsl.Property) []*productv1.PropertyDefinition {
	if len(in) == 0 {
		return nil
	}
	out := make([]*productv1.PropertyDefinition, len(in))
	for i := range in {
		p := &in[i]
		out[i] = &productv1.PropertyDefinition{
			Identifier: p.Identifier, DisplayName: p.Name, Description: p.Description,
			AccessMode: productv1.PropertyDefinition_AccessMode(p.AccessMode), //nolint:gosec // 枚举取值与 proto 一致
			DataType:   dataTypeFromTSL(&p.DataType),
		}
	}
	return out
}

func eventsFromTSL(in []tsl.Event) []*productv1.EventDefinition {
	if len(in) == 0 {
		return nil
	}
	out := make([]*productv1.EventDefinition, len(in))
	for i := range in {
		e := &in[i]
		out[i] = &productv1.EventDefinition{
			Identifier: e.Identifier, DisplayName: e.Name, Description: e.Description,
			Level:   productv1.EventDefinition_Level(e.Level), //nolint:gosec // 枚举取值与 proto 一致
			Outputs: fieldsFromTSL(e.Outputs),
		}
	}
	return out
}

func servicesFromTSL(in []tsl.Service) []*productv1.ServiceDefinition {
	if len(in) == 0 {
		return nil
	}
	out := make([]*productv1.ServiceDefinition, len(in))
	for i := range in {
		s := &in[i]
		out[i] = &productv1.ServiceDefinition{
			Identifier: s.Identifier, DisplayName: s.Name, Description: s.Description,
			CallType: productv1.ServiceDefinition_CallType(s.CallType), //nolint:gosec // 枚举取值与 proto 一致
			Inputs:   fieldsFromTSL(s.Inputs), Outputs: fieldsFromTSL(s.Outputs),
		}
	}
	return out
}

func fieldsFromTSL(in []tsl.Field) []*productv1.FieldDefinition {
	if len(in) == 0 {
		return nil
	}
	out := make([]*productv1.FieldDefinition, len(in))
	for i := range in {
		f := &in[i]
		out[i] = &productv1.FieldDefinition{
			Identifier: f.Identifier, DisplayName: f.Name, DataType: dataTypeFromTSL(&f.DataType),
		}
	}
	return out
}

func dataTypeFromTSL(dt *tsl.DataType) *productv1.DataType {
	out := &productv1.DataType{Type: productv1.DataType_Type(dt.Type)} //nolint:gosec // 枚举取值与 proto 一致
	switch {
	case dt.Int != nil:
		out.Specs = &productv1.DataType_IntegerSpecs{IntegerSpecs: &productv1.IntegerSpecs{
			Min: clonePtr(dt.Int.Min), Max: clonePtr(dt.Int.Max), Step: clonePtr(dt.Int.Step), Unit: dt.Int.Unit,
		}}
	case dt.Float != nil:
		out.Specs = &productv1.DataType_FloatSpecs{FloatSpecs: &productv1.FloatSpecs{
			Min: clonePtr(dt.Float.Min), Max: clonePtr(dt.Float.Max), Step: clonePtr(dt.Float.Step),
			Unit: dt.Float.Unit,
		}}
	case dt.Bool != nil:
		out.Specs = &productv1.DataType_BoolSpecs{BoolSpecs: &productv1.BoolSpecs{
			FalseLabel: dt.Bool.FalseLabel, TrueLabel: dt.Bool.TrueLabel,
		}}
	case dt.Enum != nil:
		items := make([]*productv1.EnumItem, len(dt.Enum.Items))
		for i, it := range dt.Enum.Items {
			items[i] = &productv1.EnumItem{Value: it.Value, Label: it.Label}
		}
		out.Specs = &productv1.DataType_EnumSpecs{EnumSpecs: &productv1.EnumSpecs{Items: items}}
	case dt.Text != nil:
		out.Specs = &productv1.DataType_TextSpecs{TextSpecs: &productv1.TextSpecs{
			MaxLengthBytes: clampInt32(dt.Text.MaxLength),
		}}
	case dt.Struct != nil:
		out.Specs = &productv1.DataType_StructSpecs{StructSpecs: &productv1.StructSpecs{
			Fields: fieldsFromTSL(dt.Struct.Fields),
		}}
	case dt.Array != nil:
		out.Specs = &productv1.DataType_ArraySpecs{ArraySpecs: &productv1.ArraySpecs{
			MaxSize: clampInt32(dt.Array.MaxSize), Item: dataTypeFromTSL(&dt.Array.Item),
		}}
	}
	return out
}

// clampInt32 把 int 转换为 int32，超出范围时取边界值（通过 Validate 的取值都在范围内，这里只防止溢出回绕）。
func clampInt32(v int) int32 {
	switch {
	case v > math.MaxInt32:
		return math.MaxInt32
	case v < math.MinInt32:
		return math.MinInt32
	default:
		return int32(v)
	}
}

// ThingModelAuditSummary 返回物模型审计记录的变更前后值（D16：只记摘要，不记全文）：contentSHA256 为规范文档的摘要，
// version 为草稿的 base_version 或版本号，要素计数含全部模块。
func ThingModelAuditSummary(m *tsl.Model, contentSHA256 string, version int64) *productv1.ThingModelAuditSummary {
	props, events, services := len(m.Properties), len(m.Events), len(m.Services)
	for i := range m.Modules {
		props += len(m.Modules[i].Properties)
		events += len(m.Modules[i].Events)
		services += len(m.Modules[i].Services)
	}
	return &productv1.ThingModelAuditSummary{
		ContentSha256: contentSHA256, Version: version, PropertyCount: clampInt32(props),
		EventCount: clampInt32(events), ServiceCount: clampInt32(services), ModuleCount: clampInt32(len(m.Modules)),
	}
}
