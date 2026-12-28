package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

// VerifyDefinition 使用租户产品引用、明确的已发布模型版本和当前设备范围，不通过全局产品键反查。
func (c *Clients) VerifyDefinition(ctx context.Context, tenant string, scope biz.Scope, spec biz.Spec,
) (biz.Population, error) {
	if proto.Size(contract.Spec(spec)) > 256<<10 {
		return biz.Population{}, biz.ErrPolicy
	}
	if spec.Kind == biz.Platform {
		return biz.Population{Objects: 1}, nil
	}
	if !biz.IsID(tenant) || !biz.IsID(spec.ProductID) {
		return biz.Population{}, biz.ErrPolicy
	}
	tid, pid := uuid.MustParse(tenant), uuid.MustParse(spec.ProductID)
	cfg, err := c.Product.ResolveProductConfig(ctx, productclient.ByID(tid, pid))
	if err != nil {
		return biz.Population{}, err
	}
	if cfg.GetTenantId() != tenant || cfg.GetProductId() != spec.ProductID ||
		cfg.GetState() != productv1.Product_STATE_PUBLISHED || cfg.GetThingModelVersion() < spec.ModelVersion {
		return biz.Population{}, biz.ErrPolicy
	}
	if spec.ModelVersion > 0 {
		doc, err := c.Product.ResolveThingModel(ctx, tid, pid, spec.ModelVersion)
		if err != nil {
			return biz.Population{}, err
		}
		if err := checkDocument(doc, spec); err != nil {
			return biz.Population{}, err
		}
	}
	return c.validateObjects(ctx, tenant, scope, spec, cfg.GetProductKey())
}

func (c *Clients) validateObjects(ctx context.Context, tenant string, s biz.Scope, spec biz.Spec, key string,
) (biz.Population, error) {
	req := scopeRequest(tenant, s)
	expected := make(map[string]bool)
	switch {
	case len(spec.DeviceIDs) > 0:
		list := &devicev1.DeviceIdList{DeviceIds: spec.DeviceIDs}
		req.Target = &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: list}
		for _, id := range spec.DeviceIDs {
			expected[id] = true
		}
	case spec.GroupID != "":
		req.Target = &devicev1.ResolveDeviceTargetsRequest_Group{Group: "deviceGroups/" + spec.GroupID}
	default:
		req.Target = &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: "product_key = " + strconv.Quote(key)}
	}
	for _, o := range spec.Overrides {
		expected[o.DeviceID] = true
	}
	var count biz.Population
	err := c.targets(ctx, req, func(t *devicev1.DeviceTarget) error {
		id := t.GetDeviceId()
		if spec.ProductID != t.GetProductId() || t.GetDisabled() {
			if expected[id] {
				return biz.ErrPolicy
			}
			if spec.ProductID != t.GetProductId() {
				count.DifferentProduct++
			} else {
				count.Disabled++
			}
			return nil
		}
		if len(spec.DeviceIDs) > 0 && !expected[id] {
			return biz.ErrUnavailable
		}
		delete(expected, id)
		count.Objects++
		return nil
	})
	if err != nil {
		return biz.Population{}, err
	}
	if len(expected) > 0 {
		return biz.Population{}, biz.ErrPolicy
	}
	return count, nil
}

func checkDocument(doc *productv1.ResolveThingModelResponse, spec biz.Spec) error {
	body := []byte(doc.GetContent())
	sum := sha256.Sum256(body)
	if doc.GetVersion() != spec.ModelVersion || hex.EncodeToString(sum[:]) != doc.GetContentSha256() {
		return biz.ErrHistory
	}
	model, err := tsl.ParseCanonical(body)
	if err != nil {
		return biz.ErrHistory.WithCause(err)
	}
	return checkModel(model, spec)
}

func checkModel(model *tsl.Model, spec biz.Spec) error {
	switch spec.Kind {
	case biz.Offline, biz.Scene, biz.Platform:
		return nil
	case biz.Event:
		if err := checkEvent(model, spec.Identifier, spec.Dimensions, spec.EventParameters); err != nil {
			return err
		}
		if spec.ClearEvent != "" {
			return checkEvent(model, spec.ClearEvent, spec.Dimensions, nil)
		}
		return nil
	case biz.Threshold, biz.Missing, biz.Aggregate:
		return checkProperties(model, spec)
	}
	return biz.ErrPolicy
}

func checkProperties(model *tsl.Model, spec biz.Spec) error {
	prefix, id := splitIdentifier(spec.Identifier)
	props := model.Properties
	if prefix != "" {
		mod := module(model, prefix)
		if mod == nil {
			return biz.ErrPolicy
		}
		props = mod.Properties
	}
	for i := range props {
		prop := &props[i]
		if id == prop.Identifier {
			return checkProperty(prop.DataType, spec)
		}
	}
	return biz.ErrPolicy
}

func splitIdentifier(ref string) (string, string) {
	m, id, ok := strings.Cut(ref, ":")
	if !ok {
		return "", ref
	}
	return m, id
}

func module(model *tsl.Model, name string) *tsl.Module {
	for i := range model.Modules {
		if model.Modules[i].Identifier == name {
			return &model.Modules[i]
		}
	}
	return nil
}

func checkEvent(model *tsl.Model, ref string, dimensions []biz.Dimension, params map[string]string) error {
	prefix, id := splitIdentifier(ref)
	events := model.Events
	if prefix != "" {
		mod := module(model, prefix)
		if mod == nil {
			return biz.ErrPolicy
		}
		events = mod.Events
	}
	for i := range events {
		event := &events[i]
		if event.Identifier != id {
			continue
		}
		fields := make(map[string]tsl.DataType, len(event.Outputs))
		for _, field := range event.Outputs {
			fields[field.Identifier] = field.DataType
		}
		if !validDimensions(fields, dimensions) {
			return biz.ErrPolicy
		}
		return checkEventParams(model, ref, fields, params)
	}
	return biz.ErrPolicy
}

func validDimensions(fields map[string]tsl.DataType, dimensions []biz.Dimension) bool {
	for _, d := range dimensions {
		if d.Constant != "" {
			continue
		}
		t := fields[d.Identifier]
		switch d.Type {
		case "BOOL":
			if t.Type != tsl.TypeBool {
				return false
			}
		case "INT":
			if t.Type != tsl.TypeInt && t.Type != tsl.TypeLong {
				return false
			}
		case "ENUM":
			if t.Type != tsl.TypeEnum || t.Enum == nil || !validEnum(t.Enum, d.Values) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func validEnum(t *tsl.EnumSpecs, values []string) bool {
	available := make(map[string]bool, len(t.Items))
	for _, item := range t.Items {
		available[strconv.FormatInt(int64(item.Value), 10)] = true
	}
	for _, value := range values {
		if !available[value] {
			return false
		}
	}
	return true
}

// 事件条件与托管规则使用同一组字面量类型。委托 TSL 校验范围、步长和枚举成员。
func checkEventParams(model *tsl.Model, ref string, fields map[string]tsl.DataType, params map[string]string) error {
	if len(params) == 0 {
		return nil
	}
	values := make(map[string]any, len(params))
	for k, v := range params {
		switch fields[k].Type {
		case tsl.TypeEnum, tsl.TypeInt, tsl.TypeLong:
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || strconv.FormatInt(n, 10) != v {
				return biz.ErrPolicy
			}
			values[k] = n
		case tsl.TypeBool:
			if v != "true" && v != "false" {
				return biz.ErrPolicy
			}
			values[k] = v == "true"
		case tsl.TypeText:
			values[k] = v
		default:
			return biz.ErrPolicy
		}
	}
	body, err := json.Marshal(values)
	if err != nil {
		return biz.ErrPolicy.WithCause(err)
	}
	validator, err := tsl.Compile(model)
	if err != nil {
		return biz.ErrHistory.WithCause(err)
	}
	if _, _, err := validator.Event(ref, body); err != nil {
		return biz.ErrPolicy.WithCause(err)
	}
	return nil
}

func checkProperty(t tsl.DataType, s biz.Spec) error {
	if s.Kind == biz.Missing {
		return nil
	}
	if s.Aggregate != nil && s.Aggregate.Operation == "COUNT" {
		if s.Unit != "" {
			return biz.ErrPolicy
		}
		return nil
	}
	unit, ok := numericUnit(t)
	if !ok {
		return biz.ErrPolicy
	}
	if s.Unit != unit {
		return biz.ErrPolicy
	}
	// SUM 的窗口累计值可以超过单笔读数的取值范围。
	if s.Aggregate != nil && s.Aggregate.Operation == "SUM" {
		return nil
	}
	if !recoverable(t, s.Parameters) {
		return biz.ErrPolicy
	}
	for _, o := range s.Overrides {
		if o.Parameters == nil || !recoverable(t, s.Parameters.Overlay(*o.Parameters)) {
			return biz.ErrOverride
		}
	}
	return nil
}

func recoverable(t tsl.DataType, p biz.Parameters) bool {
	for _, n := range []*float64{p.Threshold, p.ClearThreshold} {
		if n == nil {
			return false
		}
		if v := t.Float; v != nil && (v.Min != nil && *n < *v.Min || v.Max != nil && *n > *v.Max) {
			return false
		}
		if v := t.Int; v != nil && (v.Min != nil && *n < float64(*v.Min) || v.Max != nil && *n > float64(*v.Max)) {
			return false
		}
	}
	return true
}

func numericUnit(t tsl.DataType) (string, bool) {
	var unit string
	switch t.Type {
	case tsl.TypeInt, tsl.TypeLong:
		if t.Int != nil {
			unit = t.Int.Unit
		}
	case tsl.TypeFloat, tsl.TypeDouble:
		if t.Float != nil {
			unit = t.Float.Unit
		}
	default:
		return "", false
	}
	return unit, true
}

// VerifySilence 显式设备按同租户、同产品和实时组范围逐个校核。已失效的设备不能作为新静默目标。
func (c *Clients) VerifySilence(ctx context.Context, tenant string, scope biz.Scope, spec biz.Spec, ids []string,
) error {
	expected := make(map[string]bool, len(ids))
	for _, id := range ids {
		expected[id] = true
	}
	req := scopeRequest(tenant, scope)
	if spec.GroupID != "" {
		req.Target = &devicev1.ResolveDeviceTargetsRequest_Group{Group: "deviceGroups/" + spec.GroupID}
	} else {
		req.Target = &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: ids}}
	}
	err := c.targets(ctx, req, func(t *devicev1.DeviceTarget) error {
		if expected[t.GetDeviceId()] && !t.GetDisabled() && t.GetProductId() == spec.ProductID {
			delete(expected, t.GetDeviceId())
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(expected) > 0 {
		return biz.ErrPolicy
	}
	return nil
}
