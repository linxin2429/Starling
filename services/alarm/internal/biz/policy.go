package biz

import (
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/linxin2429/Starling/pkg/cronexpr"
)

func (d Definition) validName() bool {
	return d.DisplayName != "" && d.DisplayName == strings.TrimSpace(d.DisplayName) &&
		utf8.ValidString(d.DisplayName) && utf8.RuneCountInString(d.DisplayName) <= 128
}

// ValidateDraft 拒绝不可解释的目标与控制参数。模板、范围与授权在预览和发布时重新检查。
func (r Resource) ValidateDraft(limit int) error {
	if !r.validName() {
		return ErrPolicy.WithMetadata("field", "display_name")
	}
	switch r.Kind {
	case Policy:
		if r.Level < 1 || r.Level > 5 || len(r.Spec.Overrides) > min(limit, 500) {
			return ErrPolicy
		}
		if (r.TemplateID != "") != (r.TemplateRevision > 0) {
			return ErrPolicy
		}
		if r.TemplateID == "" && r.Spec.Kind == 0 {
			return ErrPolicy
		}
		return r.validateDisposition()
	case Template:
		return r.validateTemplate()
	case Silence:
		return r.Quiet.validate()
	case OnCall:
		_, err := r.Roster.Compile()
		return err
	default:
		return ErrPolicy
	}
}

func (r Resource) validateTemplate() error {
	if len(r.Spec.DeviceIDs) != 0 || len(r.Spec.Overrides) != 0 || r.Spec.GroupID != "" ||
		r.Spec.Kind == Scene || r.Spec.Kind == Platform {
		return ErrPolicy
	}
	fields := r.Spec.Parameters.available()
	for i, path := range r.Overridable {
		if _, ok := fields[path]; !ok || slices.Contains(r.Overridable[:i], path) {
			return ErrOverride
		}
	}
	return r.Spec.validate()
}

func (d Definition) validateDisposition() error {
	if len(d.Escalations) > 5 || d.NotifyClear && d.Route.ID == "" {
		return ErrPolicy
	}
	if d.Route.ID != "" && (!IsID(d.Route.ID) || d.Route.Revision < 1) {
		return ErrRoute
	}
	last := time.Duration(0)
	for _, step := range d.Escalations {
		if step.Offset <= last || step.Offset < 30*time.Second || step.Offset > 7*24*time.Hour ||
			step.Offset%time.Second != 0 || !IsID(step.Route.ID) || step.Route.Revision < 1 {
			return ErrPolicy
		}
		last = step.Offset
	}
	return d.validateSuppression()
}

func (d Definition) validateSuppression() error {
	if s := d.Storm; s != nil {
		if s.Window < 5*time.Second || s.Window > 300*time.Second || s.Window%time.Second != 0 ||
			s.Threshold < 2 || s.Threshold > 1000 {
			return ErrPolicy
		}
	}
	if p := d.Inhibition; p != nil {
		if d.Spec.Kind == Platform || !IsID(p.ParentPolicyID) || !IsID(p.ParentDeviceID) ||
			len(p.ChildDeviceIDs) == 0 || !validIDs(p.ChildDeviceIDs, 1000) ||
			slices.Contains(p.ChildDeviceIDs, p.ParentDeviceID) {
			return ErrPolicy
		}
	}

	return nil
}

func (s Spec) validate() error {
	if !validDimensions(s.Dimensions, s.Kind == Event || s.Kind == Scene) ||
		!s.Parameters.valid(s.Kind, s.Low) {
		return ErrPolicy
	}
	if s.Kind == Platform {
		if !s.validSecurity() {
			return ErrPolicy
		}
		return nil
	}
	if s.Platform != nil || !IsID(s.ProductID) || !validIDs(s.DeviceIDs, 500) ||
		s.GroupID != "" && (!IsID(s.GroupID) || len(s.DeviceIDs) != 0) {
		return ErrPolicy
	}
	if !s.validSource() {
		return ErrPolicy
	}
	return nil
}

func (s Spec) validSecurity() bool {
	return s.Platform != nil && s.Platform.Valid() && s.Platform.SubjectID == "" &&
		len(s.DeviceIDs) == 0 && s.GroupID == "" && s.ProductID == "" && len(s.Overrides) == 0 &&
		len(s.Dimensions) == 0 && len(s.Signals) == 0 && s.noDeviceParameters()
}

func (s Spec) noDeviceParameters() bool {
	return s.Identifier == "" && s.Unit == "" && s.ModelVersion == 0 && !s.Low && s.ClearEvent == "" &&
		s.Parameters == (Parameters{}) && s.Aggregate == nil && len(s.EventParameters) == 0
}

// Valid 验证来源组合，未登记的安全样本不能用于开警或解除。
func (s Security) Valid() bool {
	switch s.Kind {
	case "AUTH_FAILURE":
		return s.Source == "iam" && s.Scope == "IAM" || s.Source == "device" && s.Scope == "MQTT"
	case "CONNECTION_FLAP":
		return s.Source == "device" && s.Scope == "MQTT"
	case "REGISTRATION_ANOMALY":
		return s.Source == "device" && s.Scope == "REGISTRATION"
	case "QUOTA_NEAR_LIMIT":
		return s.validQuotaScope()
	case "CERT_EXPIRING":
		return s.Source == "pki" && (s.Scope == "LEAF" || s.Scope == "TENANT_CA")
	}
	return false
}

func (s Security) validQuotaScope() bool {
	switch s.Scope {
	case "DEVICE_COUNT":
		return s.Source == "device"
	case "QUOTA_PRODUCTS", "QUOTA_TSL_BYTES", "QUOTA_RULES", "QUOTA_FILE_BYTES",
		"QUOTA_FIRMWARE_BYTES", "QUOTA_QUEUED_COMMANDS", "QUOTA_CONNECTIONS", "QUOTA_DAILY_MESSAGES":
		return s.Source == "data"
	default:
		return false
	}
}

func (s Spec) validSource() bool {
	if (s.Kind == Aggregate) != (s.Aggregate != nil) ||
		s.Kind != Event && (s.ClearEvent != "" || len(s.EventParameters) > 0) {
		return false
	}
	if s.Kind == Scene {
		return s.validScene()
	}
	if len(s.Signals) != 0 {
		return false
	}
	if s.Kind == Offline {
		return s.Identifier == ""
	}
	if s.Identifier == "" || s.ModelVersion < 1 {
		return false
	}
	if s.Kind == Aggregate {
		return s.Aggregate.valid()
	}
	return s.Kind == Threshold || s.Kind == Missing || s.Kind == Event && s.ClearEvent != s.Identifier
}

func (s Spec) validScene() bool {
	return len(s.DeviceIDs) > 0 && len(s.Signals) > 0 && len(s.Overrides) == 0 && s.Identifier == "" &&
		!slices.ContainsFunc(s.Signals, func(v SignalKind) bool { return v != Raise && v != Clear })
}

func (w Window) valid() bool {
	if !slices.Contains([]string{"AVG", "MIN", "MAX", "SUM", "COUNT", "FIRST", "LAST"}, w.Operation) ||
		w.Length < time.Second || w.Length > 31*24*time.Hour || w.MinSamples < 1 || w.Length%time.Second != 0 {
		return false
	}
	_, err := cronexpr.Parse(w.Expression, w.TimeZone, w.TZDB)
	return err == nil
}

// Effective 在模板与产品参数上叠加稀疏差异。返回的是可锁定修订的完整定义。
func (d Definition) Effective(template *Definition) (Definition, error) {
	if err := d.validateDisposition(); err != nil {
		return Definition{}, err
	}
	if d.TemplateID != "" {
		if template == nil {
			return Definition{}, ErrInUse
		}
		spec, err := d.Spec.inherit(template.Spec, template.Overridable)
		if err != nil {
			return Definition{}, err
		}
		d.Spec = spec
	}
	if err := d.Spec.validate(); err != nil {
		return Definition{}, err
	}
	if len(d.Spec.Overrides) > 0 {
		merged, err := MergeOverrides(nil, d.Spec.Overrides, 500)
		if err != nil || len(merged) != len(d.Spec.Overrides) {
			return Definition{}, ErrOverride
		}
		d.Spec.Overrides = merged
	}
	for _, o := range d.Spec.Overrides {
		if template != nil && !o.Parameters.allowed(template.Overridable) {
			return Definition{}, ErrOverride
		}
		if len(d.Spec.DeviceIDs) > 0 && !slices.Contains(d.Spec.DeviceIDs, o.DeviceID) {
			return Definition{}, ErrOverride
		}
		if !d.Spec.Parameters.Overlay(*o.Parameters).valid(d.Spec.Kind, d.Spec.Low) {
			return Definition{}, ErrOverride
		}
	}
	return d, nil
}

func (s Spec) compatible(base Spec, allowed []string) error {
	if s.Kind != 0 && s.Kind != base.Kind || s.ProductID != "" && s.ProductID != base.ProductID ||
		s.ModelVersion != 0 && s.ModelVersion != base.ModelVersion ||
		s.Identifier != "" && s.Identifier != base.Identifier ||
		s.Unit != "" && s.Unit != base.Unit || s.Low && !base.Low || !s.Parameters.allowed(allowed) {
		return ErrOverride
	}

	return nil
}

func (s Spec) inherit(base Spec, allowed []string) (Spec, error) {
	if err := s.compatible(base, allowed); err != nil {
		return Spec{}, err
	}
	if s.ClearEvent != "" && s.ClearEvent != base.ClearEvent ||
		len(s.EventParameters) > 0 && !maps.Equal(s.EventParameters, base.EventParameters) ||
		s.Platform != nil || len(s.Signals) > 0 || s.Aggregate != nil || len(s.Dimensions) > 0 {
		return Spec{}, ErrOverride
	}
	base.DeviceIDs, base.GroupID, base.Overrides = s.DeviceIDs, s.GroupID, s.Overrides
	base.Parameters = base.Parameters.Overlay(s.Parameters)
	return base, nil
}

// Permissions 只从实际依赖推导权限，调用方不能缩小授权清单。
func (d Definition) Permissions() []string {
	out := []string{"alarm:alarmPolicy:publish"}
	if d.Spec.Kind == Platform {
		out = append(out, "alarm:security:read")
	} else {
		out = append(out, "device:device:read")
		if d.Spec.GroupID != "" {
			out = append(out, "device:deviceGroup:read")
		}
		if d.Spec.ModelVersion > 0 {
			out = append(out, "product:thingModel:read")
		}
		switch d.Spec.Kind {
		case Threshold, Missing, Aggregate:
			out = append(out, "data:property:read")
		case Event:
			out = append(out, "data:eventLog:read")
		case Offline:
			out = append(out, "data:statusLog:read")
		case Scene:
			out = append(out, "alarm:alarmPolicy:read", "rule:rule:publish")
		default:
		}
	}
	if d.Route.ID != "" || len(d.Escalations) > 0 {
		out = append(out, "notify:route:use")
	}
	slices.Sort(out)
	return out
}
