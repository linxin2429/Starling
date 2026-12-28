// Package contract 在告警业务类型与公开及托管契约之间做双向映射，不执行网络操作。
package contract

import (
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Map 保留原始顺序，保证去重维度、成员、步骤与输入一一对应。
func Map[T, U any](in []T, f func(T) U) []U {
	if in == nil {
		return nil
	}
	out := make([]U, len(in))
	for i := range in {
		out[i] = f(in[i])
	}
	return out
}

// Stamp 在未设置时省略时间，避免把缺失值误作 Unix 纪元。
func Stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

// Time 区分未设置与显式给出的零秒时间戳。
func Time(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

func duration(d *time.Duration) *durationpb.Duration {
	if d == nil {
		return nil
	}
	return durationpb.New(*d)
}

func span(d *durationpb.Duration) *time.Duration {
	if d == nil {
		return nil
	}
	return new(d.AsDuration())
}

func security(p *v1.AlarmPlatform) *biz.Security {
	if p == nil {
		return nil
	}
	return &biz.Security{Source: p.GetSource(), Kind: p.GetKind(), Scope: p.GetScope(), SubjectID: p.GetSubjectId()}
}

func platform(p *biz.Security) *v1.AlarmPlatform {
	if p == nil {
		return nil
	}
	return &v1.AlarmPlatform{Source: p.Source, Kind: p.Kind, Scope: p.Scope, SubjectId: p.SubjectID}
}

// Object 保持安全对象和设备二选一，不把证书标识误作设备。
func Object(o biz.Object) *v1.AlarmObject {
	if p := o.Platform; p != nil {
		return &v1.AlarmObject{Target: &v1.AlarmObject_Platform{Platform: platform(p)}}
	}
	if o.DeviceID == "" {
		return nil
	}
	d := &v1.AlarmDevice{DeviceId: o.DeviceID, ProductId: o.ProductID}
	return &v1.AlarmObject{Target: &v1.AlarmObject_Device{Device: d}}
}

// ParseObject 读取原始目标引用。
func ParseObject(o *v1.AlarmObject) biz.Object {
	return biz.Object{
		DeviceID: o.GetDevice().GetDeviceId(), ProductID: o.GetDevice().GetProductId(),
		Platform: security(o.GetPlatform()),
	}
}

// Grant 生成固定的跨服务授权引用。
func Grant(g biz.Grant) *v1.AlarmGrantRef {
	if g.ID == "" {
		return nil
	}
	return &v1.AlarmGrantRef{
		GrantId: g.ID, AuthorizerId: g.AuthorizerID, RequiredPermissions: g.Permissions,
		TenantEpoch: g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch, GrantEpoch: g.GrantEpoch,
	}
}

func parseGrant(g *v1.AlarmGrantRef) biz.Grant {
	return biz.Grant{
		ID: g.GetGrantId(), AuthorizerID: g.GetAuthorizerId(), Permissions: g.GetRequiredPermissions(),
		TenantEpoch: g.GetTenantEpoch(), PrincipalEpoch: g.GetPrincipalEpoch(), GrantEpoch: g.GetGrantEpoch(),
	}
}

func parameters(p biz.Parameters) *v1.AlarmParameters {
	if p == (biz.Parameters{}) {
		return nil
	}
	return &v1.AlarmParameters{
		Threshold: p.Threshold, ClearThreshold: p.ClearThreshold, RaiseAfter: duration(p.RaiseAfter),
		ClearAfter: duration(p.ClearAfter), MaxGap: duration(p.MaxGap), Lateness: duration(p.Lateness),
		FirstGrace: duration(p.FirstGrace), RepeatAfter: duration(p.RepeatAfter),
	}
}

func parseParameters(p *v1.AlarmParameters) biz.Parameters {
	if p == nil {
		return biz.Parameters{}
	}
	return biz.Parameters{
		Threshold: p.Threshold, ClearThreshold: p.ClearThreshold, RaiseAfter: span(p.GetRaiseAfter()),
		ClearAfter: span(p.GetClearAfter()), MaxGap: span(p.GetMaxGap()), Lateness: span(p.GetLateness()),
		FirstGrace: span(p.GetFirstGrace()), RepeatAfter: span(p.GetRepeatAfter()),
	}
}

// Override 输出稀疏差异，未覆盖字段继续省略。
func Override(o biz.Override) *v1.AlarmOverride {
	out := &v1.AlarmOverride{DeviceId: o.DeviceID}
	if o.Parameters != nil {
		out.Parameters = parameters(*o.Parameters)
	}
	return out
}

// ParseOverride 保留未指定参数的删除语义。
func ParseOverride(p *v1.AlarmOverride) biz.Override {
	out := biz.Override{DeviceID: p.GetDeviceId()}
	if p.GetParameters() != nil {
		out.Parameters = new(parseParameters(p.GetParameters()))
	}
	return out
}

func dimension(d biz.Dimension) *v1.DedupDimension {
	return &v1.DedupDimension{
		Identifier: d.Identifier, Type: d.Type, Values: d.Values, Minimum: d.Minimum,
		Maximum: d.Maximum, Constant: d.Constant,
	}
}

func parseDimension(d *v1.DedupDimension) biz.Dimension {
	return biz.Dimension{
		Identifier: d.GetIdentifier(), Type: d.GetType(), Values: d.GetValues(), Minimum: d.GetMinimum(),
		Maximum: d.GetMaximum(), Constant: d.GetConstant(),
	}
}

// Spec 输出锁定修订使用的托管定义，未编译的表达式、TSQL 和脚本不在此接口内。
func Spec(s biz.Spec) *v1.AlarmPolicySpec {
	out := &v1.AlarmPolicySpec{
		Kind: v1.AlarmKind(s.Kind), ProductId: s.ProductID, ModelVersion: s.ModelVersion, DeviceIds: s.DeviceIDs,
		GroupId: s.GroupID, Identifier: s.Identifier, Unit: s.Unit, Low: s.Low, ClearEvent: s.ClearEvent,
		Parameters: parameters(s.Parameters), Overrides: Map(s.Overrides, Override), Platform: platform(s.Platform),
		DedupDimensions: Map(s.Dimensions, dimension), AllowedSignals: Map(s.Signals,
			func(k biz.SignalKind) v1.SignalKind {
				return v1.SignalKind(k)
			}), EventParameters: s.EventParameters,
	}
	if w := s.Aggregate; w != nil {
		out.Aggregate = &v1.AlarmAggregate{
			Operation: w.Operation, Window: durationpb.New(w.Length), Expression: w.Expression, TimeZone: w.TimeZone,
			TzdbVersion: w.TZDB, MinSamples: w.MinSamples,
		}
	}
	return out
}

// ParseSpec 将模板、策略及其覆盖集转换为业务定义。
func ParseSpec(p *v1.AlarmPolicySpec) biz.Spec {
	out := biz.Spec{
		Kind: biz.Kind(p.GetKind()), ProductID: p.GetProductId(), ModelVersion: p.GetModelVersion(),
		DeviceIDs: p.GetDeviceIds(),
		GroupID:   p.GetGroupId(), Identifier: p.GetIdentifier(), Unit: p.GetUnit(),
		Low: p.GetLow(), ClearEvent: p.GetClearEvent(),
		Parameters: parseParameters(p.GetParameters()), Overrides: Map(p.GetOverrides(), ParseOverride),
		Platform: security(p.GetPlatform()), Dimensions: Map(p.GetDedupDimensions(), parseDimension),
		Signals:         Map(p.GetAllowedSignals(), func(k v1.SignalKind) biz.SignalKind { return biz.SignalKind(k) }),
		EventParameters: p.GetEventParameters(),
	}
	if w := p.GetAggregate(); w != nil {
		out.Aggregate = &biz.Window{
			Operation: w.GetOperation(), Length: w.GetWindow().AsDuration(), Expression: w.GetExpression(),
			TimeZone: w.GetTimeZone(), TZDB: w.GetTzdbVersion(), MinSamples: w.GetMinSamples(),
		}
	}
	return out
}
