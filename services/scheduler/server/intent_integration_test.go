//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/scheduler/conf"
)

// 同批同版两个立即到期的意图，只有末项能被扫描，首项必须从 outbox 进入 TIMERS。
func TestIntentRPCRecovery(t *testing.T) {
	f := environment(t)
	f.cfg.Internal.Callers["command"] = []string{conf.PermScheduleIntents}
	f.cfg.Internal.Callers["alarm"] = []string{conf.PermScheduleIntents}
	f.blockScans(t)
	first := f.start(t, "before")
	ctx := f.signed(t, "command", principal.TypeService)
	tenant := idgen.NewString()
	at := timestamppb.New(time.Now().Add(-time.Minute))
	req := &schedulerv1.ScheduleTimerIntentsRequest{}
	for _, payload := range []string{"a", "b"} {
		req.Intents = append(req.Intents, &schedulerv1.TimerIntent{
			IntentId: idgen.NewString(), Timer: &schedulerv1.TimerSpec{
				TenantId: tenant, Kind: "rrpc", Key: "k", Version: 1, FireTime: at, Payload: []byte(payload),
			},
		})
	}
	f.checkIntentAccess(t, first, req)
	registered, err := first.client.ScheduleTimerIntents(ctx, req)
	require.NoError(t, err)
	require.Len(t, registered.GetResults(), 2)
	a, b := registered.GetResults()[0], registered.GetResults()[1]
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_CREATED, a.GetOutcome())
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_REPLACED, b.GetOutcome())
	require.NotEmpty(t, a.GetFireId())
	require.NotEmpty(t, b.GetFireId())
	require.NotEqual(t, a.GetFireId(), b.GetFireId())
	first.stop(t)

	second := f.start(t, "after")
	// 让重试先于扫描。若只靠已结束版本拦截重放，此时 A 会覆盖 B 并额外生成两个 ID。
	pending, err := second.client.ScheduleTimerIntents(ctx, req)
	require.NoError(t, err)
	require.Len(t, pending.GetResults(), 2)
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_SUPERSEDED, pending.GetResults()[0].GetOutcome())
	require.Empty(t, pending.GetResults()[0].GetFireId())
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_UNCHANGED, pending.GetResults()[1].GetOutcome())
	require.Equal(t, b.GetFireId(), pending.GetResults()[1].GetFireId())
	_, err = f.admin.Exec(ctx, "GRANT SELECT ON timer TO "+f.platform)
	require.NoError(t, err)
	f.checkIntentDeliveries(t, tenant, map[string]string{a.GetFireId(): "a", b.GetFireId(): "b"})
	require.Eventually(t, func() bool {
		var state string
		return f.admin.QueryRow(ctx, "SELECT state FROM timer WHERE fire_id=$1", b.GetFireId()).Scan(&state) == nil && state == "fired"
	}, 10*time.Second, 50*time.Millisecond)
	retry, err := second.client.ScheduleTimerIntents(ctx, req)
	require.NoError(t, err)
	require.Len(t, retry.GetResults(), 2)
	for _, item := range retry.GetResults() {
		require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_SUPERSEDED, item.GetOutcome())
		require.Empty(t, item.GetFireId())
	}
	req.GetIntents()[0].GetTimer().Payload = []byte("different")
	_, err = second.client.ScheduleTimerIntents(ctx, req)
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	require.Contains(t, errorx.From(err).Metadata(), "field.intents[0].intent_id")
}

func (f *fixture) checkIntentAccess(t *testing.T, r *replica, req *schedulerv1.ScheduleTimerIntentsRequest) {
	t.Helper()
	require.Equal(t, map[string]float64{"command": 0, "processor": 0, "alarm": 0, "unknown": 0}, intentDenials(t, r))
	user := f.signed(t, "command", principal.TypeUser)
	_, err := r.client.ScheduleTimerIntents(user, req)
	require.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	for _, caller := range []string{"processor", "data", "alarm"} {
		// processor 仅有旧登记权限，data 未授权登记，alarm 有新权限但无权登记 rrpc。
		_, err = r.client.ScheduleTimerIntents(f.signed(t, caller, principal.TypeService), req)
		require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), caller)
	}
	require.Equal(t, map[string]float64{"command": 0, "processor": 1, "alarm": 1, "unknown": 2}, intentDenials(t, r))
	ctx := f.signed(t, "command", principal.TypeService)
	_, err = r.client.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{
		Timers: []*schedulerv1.TimerSpec{req.GetIntents()[0].GetTimer()},
	})
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	require.Equal(t, 5., r.metric("iot_scheduler_internal_calls_total", "denied"))
	over := make([]*schedulerv1.TimerIntent, 501)
	for i := range over {
		over[i] = req.GetIntents()[0]
	}
	for _, batch := range [][]*schedulerv1.TimerIntent{nil, over} {
		_, err = r.client.ScheduleTimerIntents(ctx, &schedulerv1.ScheduleTimerIntentsRequest{Intents: batch})
		require.Contains(t, errorx.From(err).Metadata(), "field.intents")
	}
	bad := proto.CloneOf(req)
	bad.GetIntents()[1].GetTimer().Kind = "*"
	_, err = r.client.ScheduleTimerIntents(ctx, bad)
	require.Contains(t, errorx.From(err).Metadata(), "field.intents[1].timer.kind")
	bad = proto.CloneOf(req)
	bad.GetIntents()[1].GetTimer().FireTime = timestamppb.New(time.Now().Add(8 * 24 * time.Hour))
	_, err = r.client.ScheduleTimerIntents(ctx, bad)
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	require.Contains(t, errorx.From(err).Metadata(), "field.intents[1].timer.fire_time")
}

func intentDenials(t *testing.T, r *replica) map[string]float64 {
	t.Helper()
	families, err := r.h.app.Metrics().Gather()
	require.NoError(t, err)
	calls := make(map[string]float64)
	for _, family := range families {
		if family.GetName() != "iot_scheduler_internal_calls_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			labels := make(map[string]string)
			for _, label := range m.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["method"] == schedulerv1.InternalService_ScheduleTimerIntents_FullMethodName &&
				labels["result"] == "denied" {
				calls[labels["caller"]] = m.GetCounter().GetValue()
			}
		}
	}
	return calls
}

func (f *fixture) checkIntentDeliveries(t *testing.T, tenant string, expected map[string]string) {
	t.Helper()
	ctx := t.Context()
	stream, err := f.js.Stream(ctx, mq.StreamTimers)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := stream.Info(ctx)
		return err == nil && info.State.Msgs >= 2
	}, 20*time.Second, 50*time.Millisecond)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, info.State.Msgs)
	got := make(map[string]string)
	for _, seq := range []uint64{info.State.FirstSeq, info.State.LastSeq} {
		msg, err := stream.GetMsg(ctx, seq)
		require.NoError(t, err)
		var event eventv1.TimerFired
		require.NoError(t, proto.Unmarshal(msg.Data, &event))
		require.Equal(t, mq.TimerSubject("command", "rrpc"), msg.Subject)
		require.Equal(t, tenant, event.GetTenantId())
		require.Equal(t, "k", event.GetKey())
		require.EqualValues(t, 1, event.GetVersion())
		got[event.GetFireId()] = string(event.GetPayload())
	}
	require.Equal(t, expected, got)
}
