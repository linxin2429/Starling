package service

import (
	"strconv"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func TestRequestContract(t *testing.T) {
	device := "devices/" + idgen.NewString()
	for _, n := range []int{0, 1, 50, 51, 200, 201} {
		fields := make(map[string]*structpb.Value, n)
		ids := make([]string, n)
		for i := range n {
			key := "a" + strconv.Itoa(i)
			ids[i] = key
			fields[key] = structpb.NewBoolValue(true)
		}
		props := &structpb.Struct{Fields: fields}
		set := &commandv1.SetDevicePropertiesRequest{Device: device, Properties: props}
		fetch := &commandv1.FetchDevicePropertiesRequest{Device: device, PropertyIds: ids}
		invoke := &commandv1.InvokeDeviceServiceRequest{Device: device, ServiceId: "start", Params: props}
		require.Equal(t, n > 0 && n <= 200, protovalidate.Validate(set) == nil, n)
		require.Equal(t, n <= 200, protovalidate.Validate(fetch) == nil, n)
		require.Equal(t, n <= 50, protovalidate.Validate(invoke) == nil, n)
	}
}

func TestRequestHash(t *testing.T) {
	fields := map[string]*structpb.Value{"a": structpb.NewNumberValue(2), "b": structpb.NewStringValue("hello")}
	msg := &commandv1.SetDevicePropertiesRequest{
		Device: "devices/" + idgen.NewString(), RequestId: idgen.NewString(),
		Properties: &structpb.Struct{Fields: fields},
	}
	first, err := request(msg, "SetDeviceProperties")
	require.NoError(t, err)
	require.Equal(t, msg.GetRequestId(), first.ID.String())
	msg.RequestId = idgen.NewString()
	second, err := request(msg, "SetDeviceProperties")
	require.NoError(t, err)
	require.Equal(t, first.Hash, second.Hash)
	fields["a"] = structpb.NewNumberValue(3)
	third, err := request(msg, "SetDeviceProperties")
	require.NoError(t, err)
	require.NotEqual(t, first.Hash, third.Hash)
	msg.RequestId = "invalid"
	_, err = request(msg, "SetDeviceProperties")
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
}

func TestErrorCatalog(t *testing.T) {
	RegisterMessages(errorx.NewCatalog())
	generated := map[string]int32{}
	for n := range commandv1.CommandErrorReason_name {
		if n != 0 {
			r := commandv1.CommandErrorReason(n)
			generated[r.Reason()] = r.Code()
		}
	}
	for e, en := range catalog() {
		require.NotEmpty(t, en)
		require.Equal(t, generated[e.Reason()], int32(e.Code()), e.Reason())
		delete(generated, e.Reason())
	}
	require.Empty(t, generated)
}

func TestServicePrincipals(t *testing.T) {
	_, s, _, _ := setup(t)
	device := "devices/" + idgen.NewString()
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeService, TenantID: idgen.NewString()})
	_, err := s.SetDeviceProperties(ctx, &commandv1.SetDevicePropertiesRequest{Device: device})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.FetchDeviceProperties(ctx, &commandv1.FetchDevicePropertiesRequest{Device: device})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.InvokeDeviceService(ctx, &commandv1.InvokeDeviceServiceRequest{Device: device})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.SendDeviceMessage(ctx, &commandv1.SendDeviceMessageRequest{Device: device})
	require.ErrorIs(t, err, biz.ErrDenied)
	command := "commands/" + idgen.NewString()
	_, err = s.GetCommand(ctx, &commandv1.GetCommandRequest{Name: command})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.ListCommands(ctx, &commandv1.ListCommandsRequest{})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.CancelCommand(ctx, &commandv1.CancelCommandRequest{Name: command})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.CreateBroadcast(ctx, &commandv1.CreateBroadcastRequest{})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.GetBroadcast(ctx, &commandv1.GetBroadcastRequest{Name: "broadcasts/" + idgen.NewString()})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.ListBroadcasts(ctx, &commandv1.ListBroadcastsRequest{})
	require.ErrorIs(t, err, biz.ErrDenied)
	name := "products/" + idgen.NewString() + "/commandScriptCircuit"
	_, err = s.GetCommandScriptCircuit(ctx, &commandv1.GetCommandScriptCircuitRequest{Name: name})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.OpenCommandScriptCircuit(ctx, &commandv1.OpenCommandScriptCircuitRequest{Name: name})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.ResetCommandScriptCircuit(ctx, &commandv1.ResetCommandScriptCircuitRequest{Name: name})
	require.ErrorIs(t, err, biz.ErrDenied)
}
