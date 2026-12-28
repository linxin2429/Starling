package workflow

import (
	"context"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type scriptStub struct {
	ref    scriptclient.RuleScriptRef
	output scriptclient.Output
}

func (s *scriptStub) TransformRule(
	_ context.Context, ref scriptclient.RuleScriptRef, _ uuid.UUID, _ []scriptclient.Input,
) ([]scriptclient.Output, error) {
	s.ref = ref
	return []scriptclient.Output{s.output}, nil
}

func TestScriptProjection(t *testing.T) {
	ctx := t.Context()
	a := fixtureAction(re.Script)
	a.Intent.Method = strings.Repeat("a", 64)
	cli := &scriptStub{output: scriptclient.Output{
		ID: a.View.ID, Status: scriptv1.ScriptOutput_STATUS_OK, Data: []byte(`{"i":9007199254740993}`),
	}}
	remote := &Remote{Clock: clock.NewFake(baseTime()), Script: cli}
	v, err := remote.Issue(ctx, a)
	require.NoError(t, err)
	require.Equal(t, wf.Succeeded, v.Status)
	require.Equal(t, int64(9007199254740993), v.Outputs["i"].Int)
	require.Equal(t, a.Dispatch.NodeID, cli.ref.NodeID)
	require.Equal(t, a.Intent.Method, cli.ref.SourceSHA256)
	cli.output.Data = make([]byte, 33<<10)
	v, err = remote.Issue(ctx, a)
	require.NoError(t, err)
	require.Equal(t, "SCRIPT_OUTPUT_INVALID", v.Reason)
	cli.output.Status = scriptv1.ScriptOutput_STATUS_UNSPECIFIED
	v, err = remote.Issue(ctx, a)
	require.NoError(t, err)
	require.Equal(t, "SCRIPT_REJECTED", v.Reason)
	cli.output.ID = testID()
	_, err = remote.Issue(ctx, a)
	require.Error(t, err)
}

type routeStub struct {
	notifyv1.InternalServiceClient
	result *notifyv1.DeliveryChanged
}

func (s *routeStub) GetNotificationResult(
	_ context.Context, r *notifyv1.GetNotificationResultRequest, _ ...grpc.CallOption,
) (*notifyv1.DeliveryChanged, error) {
	return s.result, protovalidate.Validate(r)
}

func (s *routeStub) RetryNotification(
	_ context.Context, r *notifyv1.RetryNotificationRequest, _ ...grpc.CallOption,
) (*notifyv1.DeliveryChanged, error) {
	return s.result, protovalidate.Validate(r)
}

func TestNotificationLookup(t *testing.T) {
	ctx := t.Context()
	a := fixtureAction(re.Notify)
	a.NotificationID = testID()
	a.Dispatch.TargetRevision = 1
	a.View.DownstreamRevision = 2
	cli := &routeStub{result: &notifyv1.DeliveryChanged{
		NotificationId: a.NotificationID,
		ActionId:       a.View.ID, BusinessKey: a.View.ID, RouteId: a.Dispatch.DestinationID,
		RouteRevision: a.Dispatch.TargetRevision,
		Revision:      3, Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE,
		Counts:    &notifyv1.DeliveryCounts{Total: 2, Delivered: 1, Failed: 1, Retryable: 1, EverAccepted: 1},
		UpdatedAt: timestamppb.New(baseTime()), State: notifyv1.NotificationState_NOTIFICATION_STATE_PARTIAL,
	}}
	remote := &Remote{Clock: clock.NewFake(baseTime()), Notify: cli}
	got, err := remote.Lookup(ctx, a)
	require.NoError(t, err)
	require.Equal(t, wf.Partial, got.Status)
	require.True(t, got.Retryable)
	_, err = remote.Issue(ctx, a)
	require.Error(t, err)
	a.RetryID = uuid.NewString()
	_, err = remote.Issue(ctx, a)
	require.NoError(t, err)
	cli.result.ActionId = testID()
	_, err = remote.Lookup(ctx, a)
	require.Error(t, err)
}

type signalStub struct {
	alarmv1.InternalServiceClient
	reply *alarmv1.GetSignalResultResponse
}

func (s *signalStub) ApplySignal(
	_ context.Context, _ *alarmv1.ApplySignalRequest, _ ...grpc.CallOption,
) (*alarmv1.ApplySignalResponse, error) {
	return &alarmv1.ApplySignalResponse{Outcome: alarmv1.SignalOutcome_SIGNAL_OUTCOME_BUFFERED}, nil
}

func (s *signalStub) GetSignalResult(
	_ context.Context, r *alarmv1.GetSignalResultRequest, _ ...grpc.CallOption,
) (*alarmv1.GetSignalResultResponse, error) {
	return s.reply, protovalidate.Validate(r)
}

func (s *signalStub) ListInstanceChanges(
	_ context.Context, r *alarmv1.ListInstanceChangesRequest, _ ...grpc.CallOption,
) (*alarmv1.ListInstanceChangesResponse, error) {
	return &alarmv1.ListInstanceChangesResponse{EarliestSeq: 2, LastSeq: 3, ThroughSeq: 3}, protovalidate.Validate(r)
}

func TestSignalProtocol(t *testing.T) {
	ctx := t.Context()
	a := fixtureAction(re.ManagedSignal)
	data, err := proto.Marshal(&alarmv1.AlarmSignal{ActionId: a.View.ID})
	require.NoError(t, err)
	a.Wire = data
	c := &signalStub{reply: &alarmv1.GetSignalResultResponse{
		AlarmId: testID(), Revision: 2, Outcome: alarmv1.SignalOutcome_SIGNAL_OUTCOME_APPLIED,
	}}
	remote := &Remote{Clock: clock.NewFake(baseTime()), Alarm: c}
	got, err := remote.Issue(ctx, a)
	require.NoError(t, err)
	require.Equal(t, wf.Accepted, got.Status)
	got, err = remote.Lookup(ctx, a)
	require.NoError(t, err)
	require.Equal(t, wf.Succeeded, got.Status)
	c.reply.ReviewRequired = true
	got, err = remote.Lookup(ctx, a)
	require.NoError(t, err)
	require.Equal(t, wf.Unknown, got.Status)
	page, err := remote.Page(ctx, a.Dispatch.TenantID, 3)
	require.NoError(t, err)
	require.Equal(t, int64(2), page.Earliest)
}

type deviceStub struct {
	devicev1.InternalServiceClient
	device *devicev1.RuleScopeDevice
}

func (s *deviceStub) BatchGetRuleScope(
	_ context.Context, r *devicev1.BatchGetRuleScopeRequest, _ ...grpc.CallOption,
) (*devicev1.BatchGetRuleScopeResponse, error) {
	return &devicev1.BatchGetRuleScopeResponse{Devices: []*devicev1.RuleScopeDevice{s.device}},
		protovalidate.Validate(r)
}

func TestOfflineEvidence(t *testing.T) {
	ctx := t.Context()
	a := fixtureAction(re.ManagedSignal)
	a.Evidence.Epoch = 7
	a.Evidence.First = baseTime()
	c := &deviceStub{device: &devicev1.RuleScopeDevice{
		DeviceId:  a.Dispatch.DeviceID,
		ProductId: a.Dispatch.ProductID, Found: true,
		Connectivity: &devicev1.DeviceConnectivity{
			State: devicev1.DeviceConnectivity_STATE_OFFLINE,
			Epoch: 7, ChangeTime: timestamppb.New(baseTime()),
		},
	}}
	remote := &Remote{Clock: clock.NewFake(baseTime()), Device: c}
	yes, err := remote.RecheckOffline(ctx, a)
	require.NoError(t, err)
	require.True(t, yes)
	c.device.Connectivity.Epoch = 8
	yes, err = remote.RecheckOffline(ctx, a)
	require.NoError(t, err)
	require.False(t, yes)
	c.device.Disabled = true
	yes, err = remote.RecheckOffline(ctx, a)
	require.NoError(t, err)
	require.False(t, yes)
}
