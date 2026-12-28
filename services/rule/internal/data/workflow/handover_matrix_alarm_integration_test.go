//go:build integration

package workflow

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// 验收 §6.4。控制实时消息、权威写入、任务领取三个顺序，通知只提交到独立测试库。
func TestHandoverMatrixAlarm(t *testing.T) {
	db, clk := integrationStore(t)
	ledger, remote := newAlarmLedger(t, clk)
	x := newAlarmFlow(t, db, clk, ledger, remote)
	ctx := t.Context()
	x.check(t, 0, 1, 0, "")
	start := db.now()
	raised := ledger.appendEvent(t, x.rig, start.Add(-time.Second), "")
	cleared := ledger.appendEvent(t, x.rig, start.Add(-time.Millisecond), raised.AlarmID)

	// 2 尚无前缀。实时 1 重复到达时，启动补查也取到相同的 1、2。
	require.NoError(t, x.engine.AcceptChange(ctx, cleared))
	x.assertPending(t, true, false)
	x.assertPrefix(t, 0, false)
	x.noChange(t)
	require.NoError(t, x.engine.AcceptChange(ctx, raised))
	require.NoError(t, x.engine.AcceptChange(ctx, raised))
	x.assertPending(t, true, true)
	x.check(t, 0, 1, 2, "")
	x.assertPrefix(t, 2, false)
	x.consume(t, &raised)
	x.assertPrefix(t, 2, false, raised)
	x.consume(t, &cleared)
	x.assertPrefix(t, 2, false, raised, cleared)
	x.noChange(t)

	// 清除后同一设备再次开警。3 只进入权威流水，从此没有实时消息触发追赶。
	clk.Advance(time.Second)
	reopened := ledger.appendEvent(t, x.rig, db.now(), "")
	require.NotEqual(t, raised.AlarmID, reopened.AlarmID)
	clk.Advance(999 * time.Millisecond)
	x.assertPending(t, false, false)
	x.noPoll(t)
	clk.Advance(time.Millisecond)
	x.check(t, 2, 1, 3, "")
	x.assertPrefix(t, 3, false, raised, cleared)
	x.consume(t, &reopened)
	x.assertPrefix(t, 3, false, raised, cleared, reopened)
	x.noChange(t)
	clk.Advance(2 * time.Second)
	x.check(t, 3, 1, 3, "")
	x.noChange(t)
	x.assertPrefix(t, 3, false, raised, cleared, reopened)

	// 4 已过保留期，5 仍可查。必须保留前缀并隔离本租户，即使 4 随后迟到。
	lost := ledger.appendEvent(t, x.rig, db.now(), reopened.AlarmID)
	clk.Advance(30*24*time.Hour + time.Second)
	ledger.appendEvent(t, x.rig, db.now(), "")
	x.check(t, 3, 5, 5, "ALARM_CHANGE_RANGE_INVALID")
	x.assertPrefix(t, 3, true, raised, cleared, reopened)
	require.NoError(t, x.engine.AcceptChange(ctx, lost))
	clk.Advance(2 * time.Second)
	x.assertPending(t, false, false)
	x.noChange(t)
	x.noPoll(t)

	// B 同号缺口通过首次主动补查拿回 1。A 的历史隔离不能影响 B，B 也不能解除 A 的隔离。
	y := newAlarmFlow(t, db, clk, ledger, remote)
	y.check(t, 0, 1, 0, "")
	first := ledger.appendEvent(t, y.rig, db.now().Add(-time.Millisecond), "")
	second := ledger.appendEvent(t, y.rig, db.now(), first.AlarmID)
	require.NoError(t, y.engine.AcceptChange(ctx, second))
	y.assertPending(t, true, false)
	y.noChange(t)
	y.check(t, 0, 1, 2, "")
	y.consume(t, &first)
	require.NoError(t, y.engine.AcceptChange(ctx, first))
	y.consume(t, &second)
	y.noChange(t)
	y.assertPrefix(t, 2, false, first, second)
	x.assertPrefix(t, 3, true, raised, cleared, reopened)
}

// 首次启用时租户已有告警历史，且前段已过保留期。
func TestHandoverMatrixAlarmStart(t *testing.T) {
	db, clk := integrationStore(t)
	ledger, remote := newAlarmLedger(t, clk)
	x := newAlarmFlow(t, db, clk, ledger, remote)
	ctx := t.Context()
	started, err := x.engine.AlarmStarted(ctx, x.tenant)
	require.NoError(t, err)
	require.False(t, started)
	expired := ledger.appendEvent(t, x.rig, db.now(), "")
	clk.Advance(30*24*time.Hour + time.Second)
	old := ledger.appendEvent(t, x.rig, db.now(), "")

	// 起点固定前到达的变化不暂存，起点取权威末号 2。
	require.NoError(t, x.engine.AcceptChange(ctx, old))
	x.assertPending(t, true, false)
	x.check(t, 0, 2, 2, "ALARM_CHANGE_RANGE_INVALID")
	started, err = x.engine.AlarmStarted(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, started)
	require.NoError(t, x.engine.AcceptChange(ctx, expired))
	require.NoError(t, x.engine.AcceptChange(ctx, old))
	x.assertPending(t, true, false)
	x.noChange(t)

	// 3 在取得末号之后、固定起点之前到达时会漏接，由随后的对账补回。
	next := ledger.appendEvent(t, x.rig, db.now(), old.AlarmID)
	x.check(t, 2, 2, 3, "")
	x.consume(t, &next)
	x.assertStart(t, 2, 3, false)

	// 重启沿用原起点。权威流水回退到已处理序号之前时隔离，迟到的同号变化不再触发。
	require.NoError(t, x.db.StartAlarm(ctx, x.tenant, 9))
	x.assertStart(t, 2, 3, false)
	ledger.streams[x.tenant] = ledger.streams[x.tenant][:2]
	clk.Advance(2 * time.Second)
	x.check(t, 3, 2, 2, "ALARM_CHANGE_RANGE_INVALID")
	x.assertStart(t, 2, 3, true)
	blocked, err := x.db.BlockAlarm(ctx, x.tenant, wf.AlarmPage{Earliest: 2, Last: 2})
	require.NoError(t, err)
	require.False(t, blocked)
	clk.Advance(2 * time.Second)
	x.noPoll(t)
}

type alarmFlowRig struct {
	*rig
	ledger *alarmLedger
}

func newAlarmFlow(t *testing.T, db *Store, clk *clock.Fake, ledger *alarmLedger, remote *Remote) *alarmFlowRig {
	t.Helper()
	x := newRig(t, db, clk)
	x.device()
	d := definition(notify("notify"))
	d.Trigger = re.Trigger{Kind: re.Alarm, PolicyID: x.cat.b.PolicyID, States: []string{"RAISED", "CLEARED"}}
	x.compile(t, d)
	x.engine.Changes = remote
	return &alarmFlowRig{rig: x, ledger: ledger}
}

func (x *alarmFlowRig) assertStart(t *testing.T, initial, applied int64, blocked bool) {
	t.Helper()
	var got struct {
		InitialSeq, AppliedSeq int64
		Blocked                bool
	}
	require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT initial_seq,applied_seq,blocked FROM rule_alarm_progress WHERE tenant_id=?`,
			x.tenant).Scan(&got).Error
	}))
	require.Equal(t, []any{initial, applied, blocked}, []any{got.InitialSeq, got.AppliedSeq, got.Blocked})
}

func (x *alarmFlowRig) assertPending(t *testing.T, check, change bool) {
	t.Helper()
	tenants, err := x.db.Tenants(t.Context(), "", 128)
	require.NoError(t, err)
	require.Contains(t, tenants, x.tenant)
	jobs, err := x.db.Pending(t.Context(), x.tenant)
	require.NoError(t, err)
	require.Equal(t, check, slices.Contains(jobs, "ALARM_CHECK"))
	require.Equal(t, change, slices.Contains(jobs, "CHANGE"))
}

func (x *alarmFlowRig) noChange(t *testing.T) {
	t.Helper()
	ok, err := x.engine.TickChange(t.Context(), x.tenant)
	require.NoError(t, err)
	require.False(t, ok)
}

func (x *alarmFlowRig) noPoll(t *testing.T) {
	t.Helper()
	ok, err := x.engine.TickAlarmCheck(t.Context(), x.tenant)
	require.NoError(t, err)
	require.False(t, ok)
}

func (x *alarmFlowRig) check(t *testing.T, after, earliest, last int64, reason string) {
	t.Helper()
	jobs, err := x.db.Pending(t.Context(), x.tenant)
	require.NoError(t, err)
	require.Contains(t, jobs, "ALARM_CHECK")
	ok, err := x.engine.TickAlarmCheck(t.Context(), x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	x.ledger.mu.Lock()
	defer x.ledger.mu.Unlock()
	require.Equal(t, []alarmRead{{
		tenant: x.tenant, at: x.clk.Now(), after: after, earliest: earliest, last: last, through: last, size: 256, reason: reason,
	}}, x.ledger.reads)
	x.ledger.reads = nil
}

func (x *alarmFlowRig) consume(t *testing.T, want *wf.Input) {
	t.Helper()
	x.assertPending(t, false, true)
	next, ok, err := x.db.NextChange(t.Context(), x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, want.Raw, next.Raw)
	require.Equal(t, want.Digest, next.Digest)
	require.Equal(t, want.AlarmSeq, next.AlarmSeq)
	require.Equal(t, want.Envelope.State, next.Envelope.State)
	x.cat.checkSelection = func(q wf.Selection) {
		require.Equal(t, x.tenant, q.TenantID)
		require.Equal(t, want.Envelope.EventTime, q.At)
	}
	ok, err = x.engine.TickChange(t.Context(), x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
}

type alarmPrefix struct {
	InitialSeq, AppliedSeq, ThroughSeq       int64
	Blocked                                  bool
	Decisions, Executions, Actions, Requests int
}

func (x *alarmFlowRig) assertPrefix(t *testing.T, through int64, blocked bool, inputs ...wf.Input) {
	t.Helper()
	var progress alarmPrefix
	var rows []struct {
		Seq, Revision, BindingRevision                        int64
		EventID, AlarmID, ActionID, NotificationID, VersionID string
		InputMID                                              string `gorm:"column:input_mid"`
		RootMID                                               string `gorm:"column:root_mid"`
		Payload, WireDigest, InputDigest                      []byte
		ReceivedAt                                            time.Time
	}
	err := x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		if err := tx.Raw(`SELECT initial_seq,applied_seq,through_seq,blocked,
   (SELECT count(*) FROM rule_input WHERE tenant_id=p.tenant_id) AS decisions,
   (SELECT count(*) FROM rule_execution WHERE tenant_id=p.tenant_id) AS executions,
   (SELECT count(*) FROM rule_action WHERE tenant_id=p.tenant_id) AS actions,
   (SELECT count(*) FROM mq_outbox WHERE tenant_id=p.tenant_id AND ce_type=?) AS requests
   FROM rule_alarm_progress p WHERE tenant_id=?`, mq.CETypeNotificationRequested, x.tenant).Scan(&progress).Error; err != nil {
			return err
		}
		return tx.Raw(`SELECT c.alarm_change_seq AS seq,c.event_id,c.revision,c.alarm_id,c.wire_digest,i.received_at,
     i.input_digest,e.input_mid,e.root_mid,e.binding_revision,e.version_id,a.id AS action_id,
     n.id AS notification_id,o.payload
   FROM rule_alarm_change c
   JOIN rule_input i ON i.tenant_id=c.tenant_id AND i.id=c.input_id AND i.input_mid=c.event_id
   JOIN rule_execution e ON e.tenant_id=i.tenant_id AND e.input_id=i.id
   JOIN rule_action a ON a.tenant_id=e.tenant_id AND a.execution_id=e.id
   JOIN rule_notification n ON n.tenant_id=a.tenant_id AND n.action_id=a.id
   JOIN mq_outbox o ON o.tenant_id=n.tenant_id AND o.id=n.outbox_id
   WHERE c.tenant_id=? AND c.applied_at IS NOT NULL AND c.body_cipher IS NULL
   ORDER BY c.alarm_change_seq`, x.tenant).Scan(&rows).Error
	})
	require.NoError(t, err)
	n := len(inputs)
	require.Equal(t, alarmPrefix{
		AppliedSeq: int64(n), ThroughSeq: through, Blocked: blocked, Decisions: n, Executions: n, Actions: n, Requests: n,
	}, progress)
	require.Len(t, rows, n)
	for i := range rows {
		in, r := &inputs[i], &rows[i]
		require.Equal(t, in.AlarmSeq, r.Seq)
		require.Equal(t, in.AlarmID, r.AlarmID)
		require.Equal(t, in.Envelope.Revision, r.Revision)
		require.Equal(t, in.Envelope.MID, r.EventID)
		require.Equal(t, in.Envelope.MID, r.InputMID)
		require.Equal(t, in.Envelope.RootMID, r.RootMID)
		require.Equal(t, in.Digest[:], r.WireDigest)
		require.Equal(t, in.Digest[:], r.InputDigest)
		require.Equal(t, in.Envelope.EventTime, r.ReceivedAt.UTC())
		require.Equal(t, x.cat.b.BindingRevision, r.BindingRevision)
		require.Equal(t, x.cat.b.VersionID, r.VersionID)
		var request eventv1.NotificationRequested
		require.NoError(t, proto.Unmarshal(r.Payload, &request))
		require.Equal(t, x.tenant, request.GetTenantId())
		require.Equal(t, r.ActionID, request.GetMid())
		require.Equal(t, r.ActionID, request.GetActionId())
		require.Equal(t, r.ActionID, request.GetBusinessKey())
		require.Equal(t, r.NotificationID, request.GetNotificationId())
		require.Equal(t, r.RootMID, request.GetRootMid())
		require.Equal(t, r.EventID, request.GetCausationMid())
	}
}
