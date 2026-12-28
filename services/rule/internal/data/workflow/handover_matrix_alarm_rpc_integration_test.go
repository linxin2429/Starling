//go:build integration

package workflow

import (
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

type alarmRead struct {
	tenant                         string
	at                             time.Time
	after, through, earliest, last int64
	size                           int32
	reason                         string
}

// 仅在内存监听。写入权威流水和投递实时事件分开，以便单独控制末条丢失。
type alarmLedger struct {
	alarmv1.UnimplementedInternalServiceServer
	mu      sync.Mutex
	clk     clock.Clock
	streams map[string][]*eventv1.DomainEvent
	reads   []alarmRead
}

func newAlarmLedger(t *testing.T, clk clock.Clock) (*alarmLedger, *Remote) {
	t.Helper()
	ledger := &alarmLedger{clk: clk, streams: make(map[string][]*eventv1.DomainEvent)}
	l := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	alarmv1.RegisterInternalServiceServer(srv, ledger)
	var g errgroup.Group
	g.Go(func() error { return srv.Serve(l) })
	t.Cleanup(func() { srv.Stop(); require.NoError(t, g.Wait()) })
	cfg := grpcx.DefaultClientConfig("passthrough:///alarm-matrix")
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, nil, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return l.DialContext(ctx)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return ledger, &Remote{Clock: clk, Alarm: alarmv1.NewInternalServiceClient(conn)}
}

// ListInstanceChanges 模拟一次单页读取，固定该次请求时的上界。保留期外仅返回范围错误。
func (l *alarmLedger) ListInstanceChanges(_ context.Context, r *alarmv1.ListInstanceChangesRequest) (
	*alarmv1.ListInstanceChangesResponse, error,
) {
	l.mu.Lock()
	defer l.mu.Unlock()
	stream := l.streams[r.GetTenantId()]
	call := alarmRead{
		tenant: r.GetTenantId(), at: l.clk.Now(), after: r.GetAfterSeq(), through: r.GetThroughSeq(),
		size: r.GetPageSize(), earliest: 1, last: int64(len(stream)),
	}
	for _, event := range stream {
		if !event.GetOccurTime().AsTime().Before(call.at.Add(-30 * 24 * time.Hour)) {
			break
		}
		call.earliest++
	}
	if call.through == 0 {
		call.through = call.last
	}
	if call.after < call.earliest-1 || call.after > call.through || call.through > call.last {
		call.reason = "ALARM_CHANGE_RANGE_INVALID"
		l.reads = append(l.reads, call)
		err := errorx.OutOfRange(call.reason, "告警变化序号超出可读范围").WithMetadata(
			"earliest_seq", strconv.FormatInt(call.earliest, 10), "last_seq", strconv.FormatInt(call.last, 10))
		return nil, grpcx.ToStatus(err, "alarm", nil, nil).Err()
	}
	l.reads = append(l.reads, call)
	return &alarmv1.ListInstanceChangesResponse{
		EarliestSeq: call.earliest, LastSeq: call.last, ThroughSeq: call.through, Changes: stream[call.after:call.through],
	}, nil
}

func (l *alarmLedger) appendEvent(t *testing.T, x *rig, at time.Time, clearID string) wf.Input {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	b := x.cat.b
	mid := uid()
	c := &alarmv1.InstanceChanged{
		AlarmId: uid(), Revision: 1, AlarmChangeSeq: int64(len(l.streams[x.tenant])) + 1,
		PolicyId: b.PolicyID, PolicyRevision: b.PolicyRevision,
		Object: &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Device{
			Device: &alarmv1.AlarmDevice{DeviceId: b.DeviceID, ProductId: b.ProductID},
		}},
		State: alarmv1.AlarmState_ALARM_STATE_FIRING, Change: "RAISED", Level: 3, Disposition: "NORMAL",
		Mid: mid, RootMid: mid, CausationMid: mid,
	}
	if clearID != "" {
		c.AlarmId, c.Revision, c.State, c.Change = clearID, 2, alarmv1.AlarmState_ALARM_STATE_CLEARED, "CLEARED"
	}
	payload, err := anypb.New(c)
	require.NoError(t, err)
	event := &eventv1.DomainEvent{
		Id: idgen.NewV7At(at).String(), TenantId: x.tenant, Type: "alarm.instance.changed", Source: "alarm",
		AggregateType: "instance", AggregateId: c.GetAlarmId(), AggregateVersion: c.GetRevision(),
		OccurTime: timestamppb.New(at), Payload: payload,
		Actor: &eventv1.Actor{Id: "alarm", Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE},
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(event)
	require.NoError(t, err)
	in, err := wire.Alarm(event, raw)
	require.NoError(t, err)
	require.False(t, in.Suppressed)
	l.streams[x.tenant] = append(l.streams[x.tenant], event)
	return in
}
