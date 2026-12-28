package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Target 仅取得受限版本的签名与输入，不加载模板、接收者或外发凭据。
func (a *Access) Target(ctx context.Context, tenant string, action ruleengine.Action) (ruleengine.Target, error) {
	if !scopeUUID(tenant) || !scopeUUID(action.Target) || action.Revision <= 0 {
		return ruleengine.Target{}, catalog.ErrDenied
	}
	var lookup Lookup
	switch action.Kind {
	case ruleengine.Subscription:
		lookup = a.Subscription
	case ruleengine.Sink:
		lookup = a.Sink
	case ruleengine.Notify:
		if a.Notifications == nil {
			return ruleengine.Target{}, catalog.ErrIncomplete
		}
		route, err := a.Notifications.GetRoute(serviceCall(ctx), &notifyv1.GetRouteRequest{
			TenantId: tenant, RouteId: action.Target, RouteRevision: action.Revision,
		})
		if err != nil {
			return ruleengine.Target{}, fmt.Errorf("复核通知路由: %w", err)
		}
		return routeTarget(route, action)
	default:
		return ruleengine.Target{}, catalog.ErrDenied
	}
	if lookup == nil {
		return ruleengine.Target{}, catalog.ErrIncomplete
	}
	target, err := lookup(serviceCall(ctx), tenant, action.Target, action.Revision)
	if err != nil {
		return ruleengine.Target{}, fmt.Errorf("复核规则转发目标: %w", err)
	}
	if target.Revision != action.Revision {
		return ruleengine.Target{}, catalog.ErrIncomplete
	}
	return target, nil
}

const notificationSource = eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE

func routeTarget(route *notifyv1.GetRouteResponse, action ruleengine.Action) (ruleengine.Target, error) {
	if !route.GetEnabled() || route.GetRouteId() != action.Target || route.GetRouteRevision() != action.Revision ||
		!slices.Contains(route.GetSources(), notificationSource) || len(route.GetDigest()) != sha256.Size {
		return ruleengine.Target{}, catalog.ErrDenied
	}
	// notify 可依路由 MaxAge 进一步缩短有效期。此处验证发送意图本身的期限与送达能力。
	if action.Timeout != 0 && (action.Timeout < time.Minute || action.Timeout > 24*time.Hour) {
		return ruleengine.Target{}, errorx.InvalidArgument("RULE_DEFINITION_INVALID", "通知期限超出范围")
	}
	if action.Completion == "SUCCEEDED" && !route.GetDeliveryCapable() {
		return ruleengine.Target{}, errorx.InvalidArgument("RULE_DEFINITION_INVALID", "通知路由不支持核验送达")
	}
	inputs, err := routeInputs(route.GetVariables(), action.Inputs)
	if err != nil {
		return ruleengine.Target{}, err
	}
	return ruleengine.Target{Revision: action.Revision, Inputs: inputs, CanComplete: route.GetDeliveryCapable()}, nil
}

func routeInputs(defs []*notifyv1.Variable, args []ruleengine.Assignment) (map[string]ruleengine.Field, error) {
	values := make(map[string]*ruleengine.Value, len(args))
	for _, arg := range args {
		if _, duplicate := values[arg.Key]; duplicate {
			return nil, errorx.InvalidArgument("RULE_DEFINITION_INVALID", "通知变量重复")
		}
		values[arg.Key] = arg.Literal
	}
	inputs := make(map[string]ruleengine.Field)
	for _, def := range defs {
		if len(def.GetSources()) != 0 && !slices.Contains(def.GetSources(), notificationSource) {
			continue
		}
		name := def.GetKey()
		field := ruleengine.Field{Type: routeType(def.GetType())}
		if _, ok := inputs[name]; ok || field.Type == "" || name == "" {
			return nil, catalog.ErrIncomplete
		}
		inputs[name] = field
		value, ok := values[name]
		if !ok && def.GetRequired() {
			return nil, errorx.InvalidArgument("RULE_DEFINITION_INVALID", "缺少通知所需变量")
		}
		if !literalOK(def, value) {
			return nil, errorx.InvalidArgument("RULE_DEFINITION_INVALID", "通知变量不符合声明范围")
		}
		delete(values, name)
	}
	if len(values) != 0 {
		return nil, errorx.InvalidArgument("RULE_DEFINITION_INVALID", "通知包含未声明或未授权的变量")
	}
	return inputs, nil
}

func routeType(t notifyv1.VariableType) ruleengine.Type {
	switch t {
	case notifyv1.VariableType_VARIABLE_TYPE_ENUM:
		return ruleengine.Text
	case notifyv1.VariableType_VARIABLE_TYPE_INTEGER:
		return ruleengine.Int
	case notifyv1.VariableType_VARIABLE_TYPE_ID:
		return ruleengine.Resource
	case notifyv1.VariableType_VARIABLE_TYPE_TIME:
		return ruleengine.Date
	default:
		return ""
	}
}

var businessIDPattern = regexp.MustCompile("^[A-Za-z0-9_-]{1,128}$")

func literalOK(def *notifyv1.Variable, v *ruleengine.Value) bool {
	if v == nil {
		return true
	}
	if !v.Valid() || v.Type != routeType(def.GetType()) {
		return false
	}
	switch v.Type {
	case ruleengine.Int:
		return v.Int >= def.GetMinimum() && v.Int <= def.GetMaximum()
	case ruleengine.Text:
		return slices.Contains(def.GetChoices(), v.Text)
	case ruleengine.Resource:
		return len(v.Text) <= int(def.GetMaxBytes()) && businessIDPattern.MatchString(v.Text)
	case ruleengine.Date:
		return timestamppb.New(time.UnixMilli(v.Int)).IsValid()
	default:
		return false
	}
}

// Signal 只允许引用已启用策略的固定修订与受控方向。
func (a *Access) Signal(ctx context.Context, t string, action ruleengine.Action) (catalog.SignalTarget, error) {
	if a.Alarms == nil || !scopeUUID(t) || !scopeUUID(action.Target) || action.Revision <= 0 {
		return catalog.SignalTarget{}, catalog.ErrIncomplete
	}
	var direction alarmv1.SignalKind
	switch action.Signal {
	case "RAISE":
		direction = alarmv1.SignalKind_SIGNAL_KIND_RAISE
	case "CLEAR":
		direction = alarmv1.SignalKind_SIGNAL_KIND_CLEAR
	default:
		return catalog.SignalTarget{}, catalog.ErrDenied
	}
	r, err := a.Alarms.GetSignalTarget(serviceCall(ctx), &alarmv1.GetSignalTargetRequest{
		TenantId: t, PolicyId: action.Target, Revision: action.Revision,
	})
	if err != nil {
		return catalog.SignalTarget{}, fmt.Errorf("复核场景告警策略: %w", err)
	}
	if !slices.Contains(r.GetAllowedSignals(), direction) {
		return catalog.SignalTarget{}, catalog.ErrDenied
	}
	return signalTarget(r)
}

func signalTarget(r *alarmv1.GetSignalTargetResponse) (catalog.SignalTarget, error) {
	devices := r.GetDeviceIds()
	dims := r.GetDedupDimensions()
	if !scopeUUID(r.GetProductId()) || len(devices) == 0 || len(devices) > 500 || len(dims) > 4 {
		return catalog.SignalTarget{}, catalog.ErrIncomplete
	}
	seen := make(map[string]bool, len(devices))
	for _, id := range devices {
		if !scopeUUID(id) || seen[id] {
			return catalog.SignalTarget{}, catalog.ErrIncomplete
		}
		seen[id] = true
	}
	out := catalog.SignalTarget{ProductID: r.GetProductId(), DeviceIDs: slices.Clone(devices)}
	clear(seen)
	for _, d := range dims {
		name := d.GetIdentifier()
		if name == "" || seen[name] {
			return catalog.SignalTarget{}, catalog.ErrIncomplete
		}
		seen[name] = true
		out.Dimensions = append(out.Dimensions, workflow.Dimension{Identifier: name, Constant: d.GetConstant()})
	}
	return out, nil
}

// Command 核对运维审核清单，返回发布摘要与需要主动披露的设备端风险。
func (a *Access) Command(_ context.Context, tenant string, m catalog.Model, action ruleengine.Action) (
	catalog.Risk, error,
) {
	s := rulecommand.Selection{
		TenantID: tenant, ProductID: m.ProductID, ModelVersion: m.Version, ScriptVersion: m.ScriptVersion,
	}
	switch action.Kind {
	case ruleengine.SetProperty:
		s.Kind = "set"
		for _, v := range action.Inputs {
			s.Identifiers = append(s.Identifiers, v.Key)
		}
	case ruleengine.InvokeService:
		s.Kind, s.Identifiers = "invoke", []string{action.Method}
	case ruleengine.M2M, ruleengine.PublishTopic:
		if action.Kind == ruleengine.M2M && !scopeUUID(action.Target) || !subscribable(m.Topics, action.Method) {
			return catalog.Risk{}, catalog.ErrDenied
		}
		s.Kind, s.Identifiers = "message", []string{action.Method}
	default:
		return catalog.Risk{}, catalog.ErrDenied
	}
	approval, err := a.Commands.Check(s)
	if err != nil {
		return catalog.Risk{}, catalog.ErrDenied
	}
	if s.Kind == "message" && approval.VerifyKey &&
		slices.ContainsFunc(action.Inputs, func(in ruleengine.Assignment) bool {
			return in.Key == "action_id"
		}) {
		return catalog.Risk{}, errorx.InvalidArgument("RULE_DEFINITION_INVALID", "动作去重键由系统写入")
	}
	return catalog.Risk{
		Digest: approval.Digest, Revision: a.Commands.Revision(),
		Dangerous: approval.Dangerous, MayRepeat: approval.MayRepeat,
	}, nil
}

// 产品可订阅通配类，但运维审批清单仍须逐一授权具体路径。
func subscribable(classes map[string]bool, path string) bool {
	for filter := range classes {
		if topic.MatchFilter(filter, path) {
			return true
		}
	}
	return false
}

// ValidateScript 仅在发布 Prepare 中验证脚本能否编译，空样例不推断用户输入的语义。
func (a *Access) ValidateScript(ctx context.Context, t, id string, s catalog.Script) error {
	sum := sha256.Sum256([]byte(s.Source))
	if hex.EncodeToString(sum[:]) != s.Digest {
		return catalog.ErrIncomplete.WithCause(scriptclient.ErrScriptCorrupted)
	}
	_, reason, err := a.TestScript(ctx, t, id, s, []byte("{}"))
	if err != nil {
		return err
	}
	if reason == "COMPILE_ERROR" || reason == "TIMEOUT" || reason == "UNSPECIFIED" {
		return errorx.InvalidArgument("RULE_DEFINITION_INVALID", "受限脚本无法编译或超时")
	}
	return nil
}

// TestScript 的输入只有一次性样例，平台从不在规则进程解释脚本。
func (a *Access) TestScript(ctx context.Context, t, id string, s catalog.Script, in []byte) ([]byte, string, error) {
	if !scopeUUID(t) {
		return nil, "", catalog.ErrDenied
	}
	if !scopeUUID(id) {
		return nil, "", catalog.ErrMissing
	}
	if a.Scripts == nil {
		return nil, "", catalog.ErrIncomplete
	}
	tenant, rule := uuid.MustParse(t), uuid.MustParse(id)
	r, err := a.Scripts.RunDraftRuleScript(serviceCall(ctx), tenant, rule, s.NodeID, s.Source,
		scriptclient.Input{ID: "sample", Data: in})
	if err != nil {
		return nil, "", fmt.Errorf("试跑规则脚本: %w", err)
	}
	if r.Output.Status != scriptv1.ScriptOutput_STATUS_OK {
		return nil, strings.TrimPrefix(r.Output.Status.String(), "STATUS_"), nil
	}
	return r.Output.Data, "", nil
}
