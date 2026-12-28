package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

var _ Views = (*Engine)(nil)

// ParseObject 仅允许具名标量。先验证重复键和 UTF-8，再按十进制解析整数，拒绝精度溢出。
func ParseObject(data []byte) (map[string]ruleengine.Reading, error) {
	var obj map[string]jsontext.Value
	if len(data) > 256<<10 || json.Unmarshal(data, &obj) != nil || obj == nil || len(obj) > 256 {
		return nil, invalid("输入必须是字段有界且无重复键的对象")
	}
	out := make(map[string]ruleengine.Reading, len(obj))
	for k, raw := range obj {
		if k == "" || len(k) > 128 {
			return nil, invalid("输入字段标识非法")
		}
		v, ok := parseScalar(raw)
		if !ok || !v.Valid() {
			return nil, invalid("输入必须为有效的有界标量")
		}
		out[k] = ruleengine.Reading{Value: v, Complete: true}
	}
	return out, nil
}

func parseScalar(raw jsontext.Value) (ruleengine.Value, bool) {
	switch raw.Kind() {
	case 't', 'f':
		return ruleengine.Value{Type: ruleengine.Bool, Bool: raw.Kind() == 't'}, true
	case '"':
		var s string
		err := json.Unmarshal(raw, &s)
		return ruleengine.Value{Type: ruleengine.Text, Text: s}, err == nil
	case '0':
		if bytes.ContainsAny(raw, "eE.") {
			v, err := strconv.ParseFloat(string(raw), 64)
			return ruleengine.Value{Type: ruleengine.Double, Double: v}, err == nil
		}
		v, err := strconv.ParseInt(string(raw), 10, 64)
		return ruleengine.Value{Type: ruleengine.Int, Int: v}, err == nil
	default:
		return ruleengine.Value{}, false
	}
}

// Run 接管已受理的 API 入口，重投沿用入口持久化的内部 MID 和时刻。
func (e *Engine) Run(ctx context.Context, r RunRequest) (ExecutionView, error) {
	if !validID(r.RuleID) || !validID(r.BindingID) || !validID(r.ActorID) || len(r.InputJSON) > 64<<10 {
		return ExecutionView{}, invalid("无效的入口或输入大小")
	}
	source := ruleengine.Manual
	if r.SourceEventID != "" {
		if !validID(r.SourceEventID) || r.AppRevision < 1 || r.AccessKeyRef == "" {
			return ExecutionView{}, forbidden()
		}
		source = ruleengine.Webhook
	}
	fields, err := ParseObject(r.InputJSON)
	if err != nil {
		return ExecutionView{}, err
	}
	in := Input{
		Envelope: ruleengine.Envelope{
			TenantID: r.TenantID, DeviceID: r.DeviceID, ProductID: r.ProductID, BindingID: r.BindingID,
			MID: r.MID, RootMID: r.MID, EventTime: r.AcceptedAt, ReceiveTime: r.AcceptedAt, Fields: fields,
			Source: source,
		}, Consumer: "rule-api", RuleID: r.RuleID, VersionID: r.VersionID, Revision: r.BindingRevision,
		Trigger: &r, ObjectType: "BINDING", Digest: sha256.Sum256(r.InputJSON),
	}
	if r.DeviceID != "" {
		in.ObjectType = "DEVICE"
	}
	out, err := e.Process(ctx, in)
	if err != nil {
		return ExecutionView{}, err
	}
	if len(out.Executions) != 1 {
		return ExecutionView{}, unknown("规则执行清单未就绪")
	}
	return out.Executions[0], nil
}

func validQuery(q Query) bool {
	return validID(q.TenantID) && q.Limit > 0 && q.Limit <= 101 && (q.AfterID == "" || validID(q.AfterID)) &&
		(q.Start.IsZero() || q.End.IsZero() || q.Start.Before(q.End))
}

// GetExecution 通过同一对象过滤条件读取单个执行，不可见和不存在返回相同结论。
func (e *Engine) GetExecution(ctx context.Context, q Query) (ExecutionView, error) {
	if !validID(q.ExecutionID) {
		return ExecutionView{}, invalid("执行 ID 非法")
	}
	q.Limit = 1
	rows, err := e.ListExecutions(ctx, q)
	if err != nil {
		return ExecutionView{}, err
	}
	if len(rows) == 0 {
		return ExecutionView{}, errorx.NotFound("RULE_EXECUTION_NOT_FOUND", "执行不存在")
	}
	return rows[0], nil
}

// ListExecutions 在数据库过滤后按执行 ID 分页。
func (e *Engine) ListExecutions(ctx context.Context, q Query) ([]ExecutionView, error) {
	if !validQuery(q) {
		return nil, invalid("执行查询范围非法")
	}
	if !q.All && len(q.DeviceIDs) == 0 {
		return nil, nil
	}
	return e.Store.ListExecutions(ctx, q)
}

// GetAction 仅限指定执行中的一个分支。
func (e *Engine) GetAction(ctx context.Context, q Query) (ActionView, error) {
	if !validID(q.ActionID) {
		return ActionView{}, invalid("动作 ID 非法")
	}
	q.Limit = 1
	rows, err := e.ListActions(ctx, q)
	if err != nil {
		return ActionView{}, err
	}
	if len(rows) == 0 {
		return ActionView{}, errorx.NotFound("RULE_ACTION_NOT_FOUND", "动作不存在")
	}
	return rows[0], nil
}

// ListActions 校验父执行和当前可见设备。
func (e *Engine) ListActions(ctx context.Context, q Query) ([]ActionView, error) {
	if !validQuery(q) || !validID(q.ExecutionID) {
		return nil, invalid("动作查询范围非法")
	}
	if !q.All && len(q.DeviceIDs) == 0 {
		return nil, nil
	}
	return e.Store.ListActions(ctx, q)
}

// ListWaits 按规则和绑定定位状态等待或分支延迟。
func (e *Engine) ListWaits(ctx context.Context, q Query) ([]WaitView, error) {
	if !validQuery(q) || !validID(q.RuleID) || !validID(q.BindingID) {
		return nil, invalid("等待查询范围非法")
	}
	if !q.All && len(q.DeviceIDs) == 0 {
		return nil, nil
	}
	return e.Store.ListWaits(ctx, q)
}

// RetryAction 只恢复经核验可重试的原动作，不重复执行已放行的后继。
func (e *Engine) RetryAction(ctx context.Context, r RetryRequest) (ActionView, error) {
	if !validID(r.RequestID) || !validID(r.ActorID) || r.Reason == "" || r.ExpectedRevision <= 0 {
		return ActionView{}, invalid("重试需要身份、理由、期望修订和请求 ID")
	}
	a, err := e.Store.Action(ctx, r.TenantID, r.ActionID)
	if err != nil {
		return ActionView{}, err
	}
	if a.View.ExecutionID != r.ExecutionID {
		return ActionView{}, forbidden()
	}
	if !canRetry(a.Intent.Kind) {
		return ActionView{}, errorx.FailedPrecondition("RULE_RETRY_UNSAFE", "动作不能安全重试")
	}
	until, err := e.authorize(ctx, a, false)
	if err != nil {
		return ActionView{}, err
	}
	return e.Store.Retry(ctx, r, RetryApproval{
		DestinationID: a.Dispatch.DestinationID, TargetRevision: a.Dispatch.TargetRevision,
		GrantID: a.Dispatch.Grant.ID, GrantEpoch: a.Dispatch.Grant.GrantEpoch, Until: until,
	})
}

func canRetry(kind ruleengine.ActionKind) bool {
	return kind == ruleengine.Sink || kind == ruleengine.Notify
}

// IsCommand 仅接受五类设备操作中的 P3 写动作，禁止将普通下行回执当作规则命令。
func IsCommand(kind ruleengine.ActionKind) bool {
	switch kind {
	case ruleengine.SetProperty, ruleengine.InvokeService, ruleengine.PublishTopic, ruleengine.M2M:
		return true
	default:
		return false
	}
}

// AuthorizeAction 在独立转发实际发送前复核可执行意图。
func (e *Engine) AuthorizeAction(ctx context.Context, tenantID, actionID string) (time.Time, error) {
	a, err := e.Store.Action(ctx, tenantID, actionID)
	if err != nil {
		return time.Time{}, err
	}
	if a.View.Status != Ready && a.View.Status != Waiting && a.View.Status != Accepted {
		return time.Time{}, forbidden()
	}
	return e.authorize(ctx, a, false)
}

// AuthorizeRead 复核已发托管消息的读取权。读取不得改动动作或签发派发许可。
func (e *Engine) AuthorizeRead(ctx context.Context, tenantID, actionID string) (time.Time, error) {
	a, err := e.Store.Action(ctx, tenantID, actionID)
	if err != nil {
		return time.Time{}, err
	}
	if a.Intent.Kind != ruleengine.Subscription || a.View.Status == Canceled || a.View.Status == Failed {
		return time.Time{}, forbidden()
	}
	return e.authorize(ctx, a, true)
}

func (e *Engine) authorize(ctx context.Context, a Action, read bool) (time.Time, error) {
	start := e.Clock.Now()
	d := a.Dispatch
	d.ReadOnly = read
	if !read && !e.permitted(d.TenantID, a.Intent.Kind) {
		return time.Time{}, forbidden()
	}
	if read {
		d.Deadline = a.View.CreatedAt.Add(72 * time.Hour)
		if a.Intent.Kind == ruleengine.Signal || a.Intent.Kind == ruleengine.ManagedSignal {
			// 告警仍在活动时原信号是持续授权的核对依据，不能套用新动作的派发期限。
			d.Deadline = start.Add(time.Second)
		}
		if a.Intent.Kind == ruleengine.Sink {
			d.Deadline = a.View.CreatedAt.Add(30 * 24 * time.Hour)
		}
	}
	if !start.Before(d.Deadline) {
		return time.Time{}, forbidden()
	}
	limit := earlier(d.Deadline, start.Add(time.Second))
	ctx, cancel := context.WithTimeout(ctx, limit.Sub(start))
	defer cancel()
	limit, err := e.authorizeAncestors(ctx, d, limit)
	if err != nil {
		return time.Time{}, err
	}
	d.Ancestors = nil
	valid, err := e.Catalog.Authorize(ctx, d)
	if err != nil {
		return time.Time{}, err
	}
	until := earlier(limit, valid)
	if valid.IsZero() || !e.Clock.Now().Before(until) || ctx.Err() != nil {
		// 租约失效只要求重新查证。明确撤权由目录返回 PermissionDenied。
		return time.Time{}, unknown("派发许可已过期，等待重新核对")
	}
	return until, nil
}

func (e *Engine) authorizeAncestors(ctx context.Context, d Dispatch, limit time.Time) (time.Time, error) {
	read := d.ReadOnly
	if len(d.Ancestors) > 3 {
		return time.Time{}, forbidden()
	}
	for i := range d.Ancestors {
		upstream := d.Ancestors[i]
		if upstream.TenantID != d.TenantID || len(upstream.Ancestors) > 0 {
			return time.Time{}, forbidden()
		}
		upstream.ReadOnly = read
		if read {
			upstream.Deadline = d.Deadline
		}
		parent, err := e.Catalog.Authorize(ctx, upstream)
		if err != nil {
			return time.Time{}, err
		}
		limit = earlier(limit, parent)
		if parent.IsZero() || !e.Clock.Now().Before(limit) || ctx.Err() != nil {
			return time.Time{}, unknown("上级场景派发许可已过期，等待重新核对")
		}
	}
	return limit, nil
}

// AuthorizeCommandDispatch 将下游提交的摘要与原命令、授权、目标逐项比较。
func (e *Engine) AuthorizeCommandDispatch(ctx context.Context, tenantID, actionID, deviceID, versionID string,
	hash []byte,
) (CommandPermit, error) {
	a, err := e.Store.Action(ctx, tenantID, actionID)
	if err != nil {
		return CommandPermit{}, err
	}
	if !IsCommand(a.Intent.Kind) || !a.Armed || a.Dispatch.DestinationID != deviceID ||
		a.Dispatch.VersionID != versionID ||
		len(hash) != sha256.Size || !bytes.Equal(hash, a.RequestHash) || !commandPending(a.View.Status) {
		return CommandPermit{}, forbidden()
	}
	permit := a.Permit
	permit.ValidUntil, err = e.authorize(ctx, a, false)
	if err != nil {
		return CommandPermit{}, err
	}
	return permit, nil
}

func commandPending(status string) bool {
	return status == Waiting || status == Ready || status == Accepted
}

// CheckNotificationAuthorization 仅为已登记的同一通知、路由修订和请求正文复核授权。
func (e *Engine) CheckNotificationAuthorization(
	ctx context.Context, tenantID, notificationID, actionID, routeID string, revision int64, digest []byte,
) (time.Time, string, error) {
	a, err := e.Store.Action(ctx, tenantID, actionID)
	if err != nil {
		return time.Time{}, "", err
	}
	if a.Intent.Kind != ruleengine.Notify || a.NotificationID != notificationID ||
		a.Dispatch.DestinationID != routeID ||
		a.Dispatch.TargetRevision != revision || len(digest) != sha256.Size || !bytes.Equal(a.RequestHash, digest) {
		return time.Time{}, "", errorx.NotFound("RULE_ACTION_NOT_FOUND", "通知与原动作不匹配")
	}
	if !commandPending(a.View.Status) {
		return time.Time{}, "", forbidden()
	}
	until, err := e.authorize(ctx, a, false)
	if err != nil {
		return time.Time{}, "", err
	}
	return until, a.Dispatch.RuleID, nil
}

// CheckManagedAction 核对信号原意图，按原成员段强读当前权限。
func (e *Engine) CheckManagedAction(ctx context.Context, tenantID, policyID string, rev int64,
	deviceID, actionID string,
) (bool, error) {
	a, err := e.Store.Action(ctx, tenantID, actionID)
	if err != nil {
		return false, err
	}
	d := a.Dispatch
	if d.DestinationID != policyID || d.TargetRevision != rev || d.DeviceID != deviceID ||
		(a.Intent.Kind != ruleengine.Signal && a.Intent.Kind != ruleengine.ManagedSignal) {
		return false, nil
	}
	_, err = e.authorize(ctx, a, true)
	if errorx.IsReason(err, errorx.ReasonPermissionDenied) {
		return false, nil
	}
	return err == nil, err
}

// GetAlarmSignal 按原顺序证据给出信号，未知结果不能生成占位。
func (e *Engine) GetAlarmSignal(ctx context.Context, k SignalKey) (SignalRecord, error) {
	if !validID(k.ObjectID) || !validID(k.PolicyID) || k.PolicyRevision < 1 || k.Sequence < 1 ||
		(k.ObjectType != "DEVICE" && k.ObjectType != "PLATFORM") || len(k.DedupValues) > 4 {
		return SignalRecord{}, invalid("告警信号身份非法")
	}
	r, err := e.Store.Signal(ctx, k)
	if err != nil {
		return SignalRecord{}, err
	}
	if r.Skipped {
		return r, nil
	}
	a, err := e.Store.Action(ctx, k.TenantID, r.ActionID)
	if err != nil {
		return SignalRecord{}, err
	}
	if _, err = e.authorize(ctx, a, true); err != nil {
		return SignalRecord{}, err
	}
	if len(r.Signal) == 0 {
		return SignalRecord{}, unknown("原信号暂不可查")
	}
	return r, nil
}

// AuthorizeSinkQuery 仅授权核实原投递的既有证据，不授权新的 SEND 调用。
func (e *Engine) AuthorizeSinkQuery(ctx context.Context, tenantID, actionID string) (time.Time, error) {
	a, err := e.Store.Action(ctx, tenantID, actionID)
	if err != nil {
		return time.Time{}, err
	}
	if a.Intent.Kind != ruleengine.Sink || a.View.Status == Canceled {
		return time.Time{}, forbidden()
	}
	return e.authorize(ctx, a, true)
}

// ManagedActions 批量核实身份后只投影原告警信号的授权依赖。调用方必须按依赖分组再次强核权。
func (e *Engine) ManagedActions(ctx context.Context, tenant string, actionIDs []string) (map[string]Dispatch, error) {
	if !validID(tenant) || len(actionIDs) == 0 || len(actionIDs) > 500 {
		return nil, invalid("告警授权核对范围非法")
	}
	for _, id := range actionIDs {
		if !validID(id) {
			return nil, invalid("告警动作身份非法")
		}
	}
	return e.Store.ManagedActions(ctx, tenant, actionIDs)
}

// CheckExpansion 在扩大输入范围前检查执行归档预留区。
func (e *Engine) CheckExpansion(ctx context.Context, tenant string) error {
	if !validID(tenant) {
		return invalid("归档预留检查缺少可信租户")
	}
	return e.Store.CheckExpansion(ctx, tenant)
}
