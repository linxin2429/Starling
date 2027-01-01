package workflow

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

// ScriptRunner 仅允许规则专池客户端，强制携带原始版本和源码摘要。
type ScriptRunner interface {
	TransformRule(
		ctx context.Context, ref scriptclient.RuleScriptRef, requestID uuid.UUID, in []scriptclient.Input,
	) ([]scriptclient.Output, error)
}

// Remote 将固定意图交给各服务生成的内部客户端，不持有租户事务。
type Remote struct {
	Clock     clock.Clock
	Device    devicev1.InternalServiceClient
	Alarm     alarmv1.InternalServiceClient
	Command   commandv1.InternalServiceClient
	Notify    notifyv1.InternalServiceClient
	Data      datav1.InternalServiceClient
	Script    ScriptRunner
	Bus       *mq.Conn
	Publisher *mq.Publisher
}

// Issue 只按首次冻结的原始请求调用。通知的新建已经通过 outbox 提交。
func (r *Remote) Issue(ctx context.Context, a wf.Action) (wf.Result, error) {
	if wf.IsCommand(a.Intent.Kind) {
		return r.issueCommand(ctx, a)
	}
	ctx, cancel := context.WithTimeout(ctx, min(2*time.Second, a.Dispatch.Deadline.Sub(r.Clock.Now())))
	defer cancel()
	if err := ctx.Err(); err != nil {
		return wf.Result{}, err
	}
	return r.issueOther(ctx, a)
}

func (r *Remote) issueCommand(ctx context.Context, a wf.Action) (wf.Result, error) {
	req := &commandv1.IssueRuleCommandRequest{}
	if proto.Unmarshal(a.Wire, req) != nil || req.GetActionId() != a.View.ID {
		return wf.Result{}, corrupt()
	}
	timeout := 5 * time.Second
	if invoke := req.GetInvoke(); invoke != nil && invoke.GetTtl() == nil {
		wait := invoke.GetTimeout().AsDuration()
		if wait == 0 {
			wait = 5 * time.Second
		}
		timeout = min(33*time.Second, wait+3*time.Second)
	}
	timeout = min(timeout, a.Dispatch.Deadline.Sub(r.Clock.Now()))
	rpc, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := rpc.Err(); err != nil {
		return wf.Result{}, err
	}
	resp, err := r.Command.IssueRuleCommand(rpc, req)
	return r.commandReply(a, resp, err)
}

func (r *Remote) issueOther(ctx context.Context, a wf.Action) (wf.Result, error) {
	switch a.Intent.Kind {
	case ruleengine.Signal, ruleengine.ManagedSignal:
		msg := &alarmv1.AlarmSignal{}
		if proto.Unmarshal(a.Wire, msg) != nil || msg.GetActionId() != a.View.ID {
			return wf.Result{}, corrupt()
		}
		resp, err := r.Alarm.ApplySignal(ctx, &alarmv1.ApplySignalRequest{
			TenantId: a.Dispatch.TenantID, RequestId: a.Dispatch.RequestID, Signal: msg,
		})
		return r.signalReply(resp, err)
	case ruleengine.Script:
		return r.transform(ctx, a)
	case ruleengine.Notify:
		if a.RetryID == "" {
			return wf.Result{}, corrupt()
		}
		n, err := r.Notify.RetryNotification(ctx, &notifyv1.RetryNotificationRequest{
			TenantId: a.Dispatch.TenantID, NotificationId: a.NotificationID, ActionId: a.View.ID,
			RequestId: a.RetryID, ExpectedRevision: a.View.DownstreamRevision,
		})
		return notificationReply(a, n, err)
	default:
		return wf.Result{}, corrupt()
	}
}

// Lookup 只查询已经持久化的业务键。未命中由引擎根据原操作的幂等性判断。
func (r *Remote) Lookup(ctx context.Context, a wf.Action) (wf.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	tenant := a.Dispatch.TenantID
	switch {
	case wf.IsCommand(a.Intent.Kind):
		resp, err := r.Command.GetRuleCommand(ctx, &commandv1.GetRuleCommandRequest{
			TenantId: tenant,
			ActionId: a.View.ID,
		})
		return r.commandReply(a, resp, err)
	case a.Intent.Kind == ruleengine.Signal || a.Intent.Kind == ruleengine.ManagedSignal:
		resp, err := r.Alarm.GetSignalResult(ctx, &alarmv1.GetSignalResultRequest{
			TenantId: tenant,
			ActionId: a.View.ID,
		})
		return r.signalReply(resp, err)
	case a.Intent.Kind == ruleengine.Notify:
		resp, err := r.Notify.GetNotificationResult(ctx, &notifyv1.GetNotificationResultRequest{
			TenantId: tenant, NotificationId: a.NotificationID, ActionId: a.View.ID,
		})
		return notificationReply(a, resp, err)
	default:
		return wf.Result{}, corrupt()
	}
}

type commandReply interface {
	GetCommandMid() string
	GetDeviceId() string
	GetVersionId() string
	GetRevision() int64
	GetTerminalRevision() int64
	GetState() commandv1.Command_State
	GetErrorReason() string
	GetDeliveryUnconfirmed() bool
	GetFinishTime() *timestamppb.Timestamp
	GetCreateTime() *timestamppb.Timestamp
	GetAttempts() int32
	GetAnswered() bool
	GetSentTime() *timestamppb.Timestamp
	GetDeliveredTime() *timestamppb.Timestamp
}

func (r *Remote) commandReply(a wf.Action, c commandReply, err error) (wf.Result, error) {
	if err != nil {
		return wf.Result{}, err
	}
	if !sameCommand(c, a) {
		return wf.Result{}, corrupt()
	}
	switch c.GetState() {
	case commandv1.Command_STATE_CREATED, commandv1.Command_STATE_QUEUED,
		commandv1.Command_STATE_SENT, commandv1.Command_STATE_DELIVERED:
		if c.GetTerminalRevision() > 0 {
			return wf.Result{}, corrupt()
		}
	case commandv1.Command_STATE_SUCCEEDED, commandv1.Command_STATE_CANCELED, commandv1.Command_STATE_EXPIRED,
		commandv1.Command_STATE_FAILED, commandv1.Command_STATE_TIMEOUT:
	default:
		return wf.Result{}, corrupt()
	}
	in := wf.Input{
		Envelope: ruleengine.Envelope{
			State: strings.TrimPrefix(c.GetState().String(), "STATE_"), Revision: c.GetRevision(),
			TerminalRevision: c.GetTerminalRevision(), DeliveryUnconfirmed: new(c.GetDeliveryUnconfirmed()),
		},
		Command: &wf.CommandFact{
			ID: c.GetCommandMid(), ErrorReason: c.GetErrorReason(), CreatedAt: wire.Optional(c.GetCreateTime()),
			SentAt: wire.Optional(c.GetSentTime()), DeliveredAt: wire.Optional(c.GetDeliveredTime()),
			FinishedAt: wire.Optional(c.GetFinishTime()), Attempts: c.GetAttempts(), Answered: c.GetAnswered(),
		},
	}
	return commandResult(in), nil
}

func sameCommand(c commandReply, a wf.Action) bool {
	return c.GetVersionId() == a.Dispatch.VersionID && c.GetDeviceId() == a.Dispatch.DestinationID &&
		wire.ID(c.GetCommandMid()) && c.GetRevision() >= 1 && c.GetTerminalRevision() <= c.GetRevision()
}

type signalReply interface {
	GetAlarmId() string
	GetRevision() int64
	GetOutcome() alarmv1.SignalOutcome
	GetReason() string
	GetReviewRequired() bool
}

func (r *Remote) signalReply(v signalReply, err error) (wf.Result, error) {
	if err != nil {
		return wf.Result{}, err
	}
	now := r.Clock.Now()
	out := wf.Result{DownstreamID: v.GetAlarmId(), Reason: v.GetReason(), AcceptedAt: now}
	if v.GetReviewRequired() {
		out.Status = wf.Unknown
		return out, nil
	}
	switch v.GetOutcome() {
	case alarmv1.SignalOutcome_SIGNAL_OUTCOME_BUFFERED:
		out.Status = wf.Accepted
		return out, nil
	case alarmv1.SignalOutcome_SIGNAL_OUTCOME_APPLIED:
		out.Status = wf.Succeeded
	case alarmv1.SignalOutcome_SIGNAL_OUTCOME_SKIPPED, alarmv1.SignalOutcome_SIGNAL_OUTCOME_STALE:
		out.Status = wf.Skipped
	default:
		return wf.Result{}, corrupt()
	}
	out.CompletedAt = now
	out.Revision = v.GetRevision()
	return out, nil
}

func notificationReply(a wf.Action, d *notifyv1.DeliveryChanged, err error) (wf.Result, error) {
	if err != nil {
		return wf.Result{}, err
	}
	if d.GetNotificationId() != a.NotificationID || d.GetActionId() != a.View.ID ||
		d.GetRouteId() != a.Dispatch.DestinationID || d.GetRouteRevision() != a.Dispatch.TargetRevision {
		return wf.Result{}, corrupt()
	}
	return wire.Notification(d)
}

// RecheckOffline 返回设备是否仍处于这次离线。会话代更大说明已经重新连接；同一会话代内 OFFLINE 是最终状态，不比较断开时刻，
// 它在事件、device 和规则状态中的精度各不相同。device 还没有处理到这次离线时无法判断，返回错误，由调用方重试。
func (r *Remote) RecheckOffline(ctx context.Context, s wf.OfflineSpan) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	reply, err := r.Device.BatchGetRuleScope(ctx, &devicev1.BatchGetRuleScopeRequest{
		TenantId: s.TenantID, DeviceIds: []string{s.DeviceID}, IncludeConnectivity: true,
	})
	if err != nil {
		return false, err
	}
	if len(reply.GetDevices()) != 1 {
		return false, corrupt()
	}
	v := reply.GetDevices()[0]
	if !v.GetFound() || v.GetDisabled() || v.GetDeviceId() != s.DeviceID || v.GetProductId() != s.ProductID {
		return false, nil
	}
	c := v.GetConnectivity()
	switch {
	case c.GetEpoch() > s.Epoch:
		return false, nil
	case c.GetEpoch() == s.Epoch && c.GetState() == devicev1.DeviceConnectivity_STATE_OFFLINE:
		return true, nil
	default:
		return false, unavailable("device 还没有处理到这次离线")
	}
}

func (r *Remote) transform(ctx context.Context, a wf.Action) (wf.Result, error) {
	replies, err := r.IssueScripts(ctx, []wf.Action{a})
	if err != nil {
		return wf.Result{}, err
	}
	return replies[0].Result, replies[0].Err
}

func (r *Remote) scriptResult(item scriptclient.Output) (wf.Result, error) {
	if item.Err != nil {
		return wf.Result{}, item.Err
	}
	out := wf.Result{CompletedAt: r.Clock.Now(), Revision: 1, Status: wf.Failed}
	if item.Status != scriptv1.ScriptOutput_STATUS_OK {
		out.Reason = "SCRIPT_REJECTED"
		return out, nil
	}
	fields, valid := scriptOutput(item.Data)
	if !valid {
		out.Reason = "SCRIPT_OUTPUT_INVALID"
		return out, nil
	}
	out.Status = wf.Succeeded
	out.Outputs = make(map[string]ruleengine.Value, len(fields))
	for key := range fields {
		f := fields[key]
		out.Outputs[key] = f.Value
	}
	return out, nil
}

func scriptOutput(data []byte) (map[string]ruleengine.Reading, bool) {
	if len(data) > 32<<10 {
		return nil, false
	}
	fields, err := wf.ParseObject(data)
	return fields, err == nil
}

// alarmBounds 读取越界响应中的权威两端。缺少任一端时保留原错误，不推断历史状态。
func alarmBounds(err error) (wf.AlarmPage, error) {
	md := errorx.From(err).Metadata()
	earliest, first := strconv.ParseInt(md["earliest_seq"], 10, 64)
	last, second := strconv.ParseInt(md["last_seq"], 10, 64)
	if first != nil || second != nil {
		return wf.AlarmPage{}, err
	}
	return wf.AlarmPage{Earliest: earliest, Last: last, Through: last}, nil
}

// Page 根据租户级连续前缀查回原始告警事件。分页未完时下轮从已处置序号继续核实。
func (r *Remote) Page(ctx context.Context, tenant string, after int64) (wf.AlarmPage, error) {
	result, err := r.Alarm.ListInstanceChanges(ctx, &alarmv1.ListInstanceChangesRequest{
		TenantId: tenant, AfterSeq: after, PageSize: 256,
	})
	if errorx.IsReason(err, "ALARM_CHANGE_RANGE_INVALID") {
		return alarmBounds(err)
	}
	if err != nil {
		return wf.AlarmPage{}, err
	}
	p := wf.AlarmPage{Earliest: result.GetEarliestSeq(), Last: result.GetLastSeq(), Through: result.GetThroughSeq()}
	for _, change := range result.GetChanges() {
		in, e := wire.Alarm(change, nil)
		if e != nil {
			return p, e
		}
		p.Changes = append(p.Changes, in)
	}
	return p, nil
}
