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
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 同批登记两个已到期的版本，扫描暂停。只有末版能被扫描，首版必须从 outbox 进入 TIMERS。
// 换副本后重试原批，不能再生成 ID。
func TestReplacementRecovery(t *testing.T) {
	f := environment(t)
	f.blockScans(t)
	first := f.start(t, "before")
	ctx := f.signed(t, "command", principal.TypeService)
	tenant := idgen.NewString()
	at := timestamppb.New(time.Now().Add(-time.Minute))
	req := &schedulerv1.ScheduleTimersRequest{}
	for i, payload := range []string{"a", "b"} {
		req.Timers = append(req.Timers, &schedulerv1.TimerSpec{
			TenantId: tenant, Kind: "rrpc", Key: "k", Version: int64(i + 1), FireTime: at, Payload: []byte(payload),
		})
	}
	registered, err := first.client.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	require.Len(t, registered.GetResults(), 2)
	a, b := registered.GetResults()[0], registered.GetResults()[1]
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_CREATED, a.GetOutcome())
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_REPLACED, b.GetOutcome())
	require.NotEqual(t, a.GetFireId(), b.GetFireId())
	first.stop(t)

	second := f.start(t, "after")
	retry, err := second.client.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	for _, item := range retry.GetResults() {
		require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_SUPERSEDED, item.GetOutcome())
		require.Empty(t, item.GetFireId())
	}
	_, err = f.admin.Exec(ctx, "GRANT SELECT ON timer TO "+f.platform)
	require.NoError(t, err)
	f.checkDeliveries(t, tenant, map[string]string{a.GetFireId(): "a", b.GetFireId(): "b"})
	require.Eventually(t, func() bool {
		var state string
		return f.admin.QueryRow(ctx, "SELECT state FROM timer WHERE fire_id=$1", b.GetFireId()).Scan(&state) == nil && state == "fired"
	}, 10*time.Second, 50*time.Millisecond)
}

func (f *fixture) checkDeliveries(t *testing.T, tenant string, expected map[string]string) {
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
		got[event.GetFireId()] = string(event.GetPayload())
	}
	require.Equal(t, expected, got)
}
