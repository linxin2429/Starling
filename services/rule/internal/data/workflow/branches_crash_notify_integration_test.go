//go:build integration

package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/notifyclient"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type (
	branchCommand = commandv1.InternalServiceClient
	branchNotify  = notifyv1.InternalServiceClient
)

type branchReceiver struct {
	object, http []byte
	branchCommand
	branchNotify
	t       *testing.T
	b       *branchRun
	notice  *eventv1.NotificationRequested
	retryID string
	digest  [32]byte
	effects map[string]string
	calls   int
}

// 从已提交的通知出站箱读取一次投递的精确正文。第一次明确拒绝，只有原目标和原业务键才可补偿。
func newBranchReceiver(t *testing.T, b *branchRun) *branchReceiver {
	t.Helper()
	a := b.original["notice"]
	var row struct{ Payload []byte }
	require.NoError(t, b.db.transaction(t.Context(), b.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw("SELECT payload FROM mq_outbox WHERE tenant_id=? AND id=?", b.tenant, a.View.ID).Scan(&row))
	}))
	raw := row.Payload
	n := new(eventv1.NotificationRequested)
	require.NoError(t, proto.Unmarshal(raw, n))
	require.Equal(t, a.Wire, raw)
	require.Equal(t, a.View.ID, n.GetBusinessKey())
	require.Equal(t, b.config.Route, n.GetRouteId())
	digest, err := notifyclient.Digest(n)
	require.NoError(t, err)
	require.Equal(t, digest[:], a.RequestHash)
	return &branchReceiver{t: t, b: b, notice: n, digest: digest, effects: map[string]string{}}
}

// 逐次记收件事实；接收器本身不做静默去重，任何额外实收都使断言失败。
func (r *branchReceiver) record(t *testing.T, kind, id string, digest [32]byte) {
	t.Helper()
	require.NotZero(t, digest)
	require.NotContains(t, r.effects, kind)
	r.effects[kind] = id
}

func (r *branchReceiver) IssueRuleCommand(context.Context, *commandv1.IssueRuleCommandRequest, ...grpc.CallOption) (
	*commandv1.IssueRuleCommandResponse, error,
) {
	r.t.Fatal("接管后不得重复下发已成功设备命令")
	return nil, denied()
}

func (r *branchReceiver) result(ctx context.Context, tenant, action, id string) *notifyv1.DeliveryChanged {
	n := r.notice
	t := r.t
	require.Equal(t, n.GetNotificationId(), id)
	require.Equal(t, n.GetTenantId(), tenant)
	require.Equal(t, n.GetActionId(), action)
	_, scope, err := r.b.engine.CheckNotificationAuthorization(ctx, tenant, id, action,
		n.GetRouteId(), n.GetRouteRevision(), r.digest[:])
	require.NoError(t, err)
	require.Equal(t, r.b.run.RuleID, scope)
	return &notifyv1.DeliveryChanged{
		ActionId: action, NotificationId: id, RouteId: n.GetRouteId(), RouteRevision: n.GetRouteRevision(),
		Source: n.GetSource(), BusinessKey: n.GetBusinessKey(), UpdatedAt: timestamppb.New(r.b.db.now()),
	}
}

func (r *branchReceiver) GetNotificationResult(ctx context.Context, q *notifyv1.GetNotificationResultRequest,
	_ ...grpc.CallOption,
) (*notifyv1.DeliveryChanged, error) {
	out := r.result(ctx, q.GetTenantId(), q.GetActionId(), q.GetNotificationId())
	out.Counts = &notifyv1.DeliveryCounts{Total: 1, Failed: 1, Retryable: 1}
	out.State = notifyv1.NotificationState_NOTIFICATION_STATE_FAILED
	out.Reason = "RECIPIENT_REJECTED"
	out.Revision = 1
	return out, nil
}

func (r *branchReceiver) RetryNotification(ctx context.Context, q *notifyv1.RetryNotificationRequest,
	_ ...grpc.CallOption,
) (*notifyv1.DeliveryChanged, error) {
	require.Equal(r.t, r.retryID, q.GetRequestId())
	require.Equal(r.t, int64(1), q.GetExpectedRevision())
	out := r.result(ctx, q.GetTenantId(), q.GetActionId(), q.GetNotificationId())
	r.calls++
	r.record(r.t, "notice", q.GetActionId(), r.digest)
	out.Counts = &notifyv1.DeliveryCounts{Total: 1, Delivered: 1, EverAccepted: 1}
	out.State = notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED
	out.Revision = 2
	return out, nil
}

// 授权替身只接受本轮操作人的完整通知重试权限，缺少任一权限即拒绝。
type branchAccess struct {
	catalog.Access
	tenant, actor string
	enabled       bool
}

func (a *branchAccess) Valid() bool       { return a.enabled }
func (a *branchAccess) CanDispatch() bool { return a.enabled }
func (a *branchAccess) Check(_ context.Context, tenant string, checks []catalog.Check) (
	[]wf.Grant, catalog.Lease, error,
) {
	if tenant != a.tenant || !a.enabled || len(checks) != 1 || !checks[0].RequireAll {
		return nil, nil, catalog.ErrDenied
	}
	g := checks[0].Grant
	if g.AuthorizerID != a.actor || g.PrincipalType != "USER" ||
		!slices.Equal(g.Permissions, []string{"notify:route:use", "rule:action:retry"}) {
		return nil, nil, catalog.ErrDenied
	}
	return []wf.Grant{g}, a, nil
}

func (b *branchRun) retryNotice(t *testing.T) {
	t.Helper()
	v := b.actions(t)
	operator := uid()
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		ID: operator, TenantID: b.tenant, Type: principal.TypeUser, DataScope: principal.ScopeAll,
	})
	request := func(node string) wf.RetryRequest {
		a := v[node].View
		return wf.RetryRequest{
			TenantID: b.tenant, ExecutionID: b.executionID, ActionID: a.ID, ActorID: operator,
			ExpectedRevision: a.Revision, RequestID: uuid.NewV4().String(), Reason: "受控收件人已恢复",
		}
	}
	for _, node := range []string{"fan", "archive", "forward"} {
		_, err := b.engine.RetryAction(ctx, request(node))
		require.Error(t, err, node)
	}
	auth := &branchAccess{tenant: b.tenant, actor: operator}
	api := catalog.New(nil, auth, b.clk, uid(), nil)
	api.Attach(b.engine)
	allow := func(tenant string) bool { return tenant == b.tenant }
	api.SetRollout(allow, allow)
	retry := func(req wf.RetryRequest) (wf.ActionView, error) {
		return api.Retry(ctx, catalog.Change{
			Actor:    catalog.Actor{TenantID: req.TenantID, ID: req.ActorID, Type: "USER", All: true, Direct: true},
			Expected: req.ExpectedRevision, RequestID: req.RequestID, Reason: req.Reason,
		}, req.ExecutionID, req.ActionID)
	}
	_, err := retry(request("notice"))
	require.ErrorIs(t, err, catalog.ErrDenied)
	auth.enabled = true
	b.cat.authorize = func(wf.Dispatch) error { return denied() }
	_, err = retry(request("notice"))
	require.ErrorIs(t, err, denied())
	b.cat.authorize = func(d wf.Dispatch) error {
		if d.Grant.ID != b.run.Grant.ID || d.TargetRevision != 1 || d.DestinationID != b.config.Route {
			return denied()
		}
		return nil
	}
	r := request("notice")
	b.receiver.retryID = r.RequestID
	retried, err := retry(r)
	require.NoError(t, err)
	require.Equal(t, wf.Ready, retried.Status)
	again, err := retry(r)
	require.NoError(t, err)
	// 重放的结果由保存的 JSON 恢复，时间可能使用另一种时区表示，按序列化内容比较。
	first, err := json.Marshal(retried)
	require.NoError(t, err)
	replayed, err := json.Marshal(again)
	require.NoError(t, err)
	require.JSONEq(t, string(first), string(replayed))
	a := b.claim(t, "RECEIPT")
	require.Equal(t, r.ActionID, a.View.ID)
	require.Equal(t, r.RequestID, a.RetryID)
	require.Equal(t, b.original["notice"].Wire, a.Wire)
	require.NoError(t, b.engine.Deliver(t.Context(), a))
	b.auditRetry(t, r)
}

func (b *branchRun) auditRetry(t *testing.T, r wf.RetryRequest) {
	t.Helper()
	var rows []struct{ Payload []byte }
	require.NoError(t, b.db.transaction(t.Context(), b.tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw("SELECT payload FROM mq_outbox WHERE tenant_id=? AND subject='audit.rule.rule_action.retried'",
			b.tenant).Scan(&rows).Error
	}))
	require.Len(t, rows, 1)
	record := new(eventv1.AuditRecord)
	require.NoError(t, proto.Unmarshal(rows[0].Payload, record))
	require.Equal(t, r.ActorID, record.GetActor().GetId())
	require.Equal(t, "ruleExecutions/"+r.ExecutionID+"/actions/"+r.ActionID, record.GetResourceName())
	old, current := record.GetOldValue().GetFields(), record.GetNewValue().GetFields()
	for key, value := range map[string]string{
		"destination_id": b.config.Route, "target_revision": "1",
		"grant_id": b.config.Binding.Grant.ID, "grant_epoch": "1",
	} {
		require.Equal(t, value, old[key].GetStringValue(), key)
		require.Equal(t, value, current[key].GetStringValue(), key)
	}
	require.Equal(t, wf.Failed, old["status"].GetStringValue())
	require.Equal(t, wf.Ready, current["status"].GetStringValue())
	require.Equal(t, strconv.FormatInt(r.ExpectedRevision, 10), old["revision"].GetStringValue())
	require.Equal(t, strconv.FormatInt(r.ExpectedRevision+1, 10), current["revision"].GetStringValue())
	require.Equal(t, r.RequestID, current["request_id"].GetStringValue())
	require.Equal(t, fmt.Sprintf("%x", sha256.Sum256([]byte(r.Reason))), current["reason_sha256"].GetStringValue())
	require.NotContains(t, record.String(), r.Reason)
}

func (b *branchRun) checkFinal(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	b.cat.authorize = nil
	b.clk.Advance(2 * time.Minute)
	b.cat.now = b.db.now()
	// UNKNOWN 只允许按原键读回，不能再领取发送尝试。
	verify := b.claim(t, "RECEIPT")
	require.Equal(t, b.original["forward"].View.ID, verify.View.ID)
	require.NoError(t, b.engine.Deliver(ctx, verify))
	_, ok, err := b.sinks.work.Claim(ctx, b.tenant, false)
	require.NoError(t, err)
	require.False(t, ok)
	v, err := b.engine.Run(ctx, b.run)
	require.NoError(t, err)
	require.Equal(t, b.executionID, v.ID)
	require.Equal(t, wf.Unknown, b.execution(t, b.executionID).Status)
	b.noWork(t, "COMMAND")
	b.noWork(t, "RECEIPT")
	actions := b.actions(t)
	for node, want := range map[string]string{
		"fan": wf.Succeeded, "archive": wf.Succeeded, "notice": wf.Succeeded, "forward": wf.Unknown,
	} {
		a, original := actions[node], b.original[node]
		require.Equal(t, want, a.View.Status, node)
		require.Equal(t, original.View.ID, a.View.ID)
		require.Equal(t, original.View.StepPath, a.View.StepPath)
		require.Equal(t, original.Dispatch.DestinationID, a.Dispatch.DestinationID)
		require.Equal(t, original.RequestHash, a.RequestHash)
	}
	require.Equal(t, 1, b.receiver.calls)
	require.Contains(t, string(b.receiver.object), actions["archive"].View.ID)
	require.Contains(t, string(b.receiver.http), actions["forward"].View.ID)
	require.Equal(t, map[string]string{
		"device": actions["fan"].View.ID, "object": actions["archive"].View.ID,
		"http": actions["forward"].View.ID, "notice": actions["notice"].View.ID,
	}, b.receiver.effects)
	b.checkLedger(t)
	t.Logf("mid=%s execution=%s actions=4 device=1 notice=1 s3=1 http=1 status=UNKNOWN",
		b.run.MID, b.executionID)
}

func (b *branchRun) checkLedger(t *testing.T) {
	t.Helper()
	type counts struct {
		Inputs, Executions, Actions, Branches, Notifications, Retries, Deliveries int
		Writes, Confirmed, Ambiguous                                              int
	}
	var got counts
	err := b.db.transaction(t.Context(), b.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`WITH own AS (SELECT ?::uuid AS tenant_id)
 SELECT
 (SELECT count(*) FROM rule_input JOIN own USING (tenant_id) WHERE input_mid=?) AS inputs,
 (SELECT count(*) FROM rule_execution JOIN own USING (tenant_id)) AS executions,
 (SELECT count(*) FROM rule_action JOIN own USING (tenant_id)) AS actions,
 (SELECT count(*) FROM rule_branch JOIN own USING (tenant_id)) AS branches,
 (SELECT count(*) FROM rule_notification JOIN own USING (tenant_id)) AS notifications,
 (SELECT count(*) FROM rule_request JOIN own USING (tenant_id) WHERE method='workflow.retry') AS retries,
 (SELECT count(*) FROM rule_delivery JOIN own USING (tenant_id)) AS deliveries,
 count(*) AS writes,
 count(*) FILTER (WHERE action_id=? AND outcome='CONFIRMED' AND credential_version=1) AS confirmed,
 count(*) FILTER (WHERE action_id=? AND outcome='AMBIGUOUS' AND credential_version=2) AS ambiguous
 FROM rule_delivery_attempt JOIN own USING (tenant_id)
 WHERE purpose='SEND' AND authorized_at IS NOT NULL AND started_at IS NOT NULL AND finished_at IS NOT NULL`,
			b.tenant, b.run.MID, b.original["archive"].View.ID, b.original["forward"].View.ID).Scan(&got))
	})
	require.NoError(t, err)
	require.Equal(t, counts{
		Inputs: 1, Executions: 1, Actions: 4, Branches: 4, Notifications: 1, Retries: 1,
		Deliveries: 2, Writes: 2, Confirmed: 1, Ambiguous: 1,
	}, got)
}
