package service

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

func TestDLQPayload(t *testing.T) {
	wrap := func(msg proto.Message) []byte {
		t.Helper()
		payload, err := anypb.New(msg)
		require.NoError(t, err)
		body, err := proto.Marshal(&eventv1.DomainEvent{Payload: payload})
		require.NoError(t, err)
		return body
	}
	user := &iamv1.User{Password: idgen.New().String(), Email: "nobody@example.invalid"}
	data := dlqDomainPayload(wrap(user), &iamv1.User{})
	require.NotNil(t, data)
	values := data.AsMap()["payload"].(map[string]any)
	require.Equal(t, audit.Mask, values["password"])
	require.NotContains(t, data.String(), user.GetPassword())
	const typ = "iot.iam.department.deleted.v1"
	value := dlqPayload(typ, wrap(&iamv1.DepartmentDeletedPayload{DepartmentId: "dept"}))
	require.JSONEq(t, `{"payload":{"@type":"type.googleapis.com/iot.iam.v1.DepartmentDeletedPayload","department_id":"dept"}}`, value)
	require.JSONEq(t, "{}", dlqPayload(typ, nil))
	require.NotEmpty(t, dlqPayload(typ, wrap(&iamv1.DepartmentDeletedPayload{})))
	require.Empty(t, dlqPayload(typ, []byte{0xff}))
	require.Empty(t, dlqPayload(typ, wrap(user)))
	require.Empty(t, dlqPayload("unknown", nil))
	require.Empty(t, dlqPayload(mq.CETypeStatusChanged, []byte{0xff}))
	for event := range dlqEnvelopeTypes {
		require.JSONEq(t, "{}", dlqPayload(event, nil), event)
	}
	for event, body := range dlqDomainTypes {
		require.NotEmpty(t, dlqPayload(event, wrap(body)), event)
	}
}

func TestDLQRequestValidation(t *testing.T) {
	uc := dlq.New(audit.PlatformTenantID, nil, nil, nil, nil, 100)
	_, err := NewDLQService(uc, "", "")
	require.Error(t, err)
	s, err := NewDLQService(uc, strings.Repeat("p", 32), "")
	require.NoError(t, err)
	_, err = s.ListDlqMessages(t.Context(), &datav1.ListDlqMessagesRequest{})
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	_, err = s.ListDlqReplayTasks(t.Context(), &datav1.ListDlqReplayTasksRequest{})
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, TenantID: audit.PlatformTenantID, ID: idgen.New().String(),
	})
	for _, filter := range []string{
		"state = unknown", "consumer != dlqConsumers/iam.iam-audit", "consumer = x", "unknown = 1",
	} {
		_, err = s.ListDlqMessages(ctx, &datav1.ListDlqMessagesRequest{Filter: filter})
		require.ErrorIs(t, err, listing.InvalidFilter(""))
	}
	for _, request := range []*datav1.ListDlqReplayTasksRequest{
		{Filter: "unknown = x"},
		{Filter: "state = STATE_UNSPECIFIED"},
		{Filter: "create_time > yesterday"},
		{Filter: "consumer = broken"},
		{Filter: "consumer != dlqConsumers/iam.iam-audit"},
		{PageToken: "broken"},
	} {
		_, err = s.ListDlqReplayTasks(ctx, request)
		require.ErrorIs(t, err, errorx.InvalidField("filter", ""))
	}
	for _, name := range []string{"", "dlqMessages/0", "dlqMessages/01", "dlqMessages/abc", "dlqMessages/-1", "other/1"} {
		_, err = s.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrDLQMessageNotFound)
		_, err = s.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrDLQMessageNotFound)
		_, err = s.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrDLQMessageNotFound)
	}
	_, err = s.GetDlqReplayTask(ctx, &datav1.GetDlqReplayTaskRequest{Name: "invalid"})
	require.ErrorIs(t, err, biz.ErrDLQReplayTaskNotFound)
	_, err = s.CancelDlqReplayTask(ctx, &datav1.CancelDlqReplayTaskRequest{Name: "invalid"})
	require.ErrorIs(t, err, biz.ErrDLQReplayTaskNotFound)
	_, err = s.CreateDlqReplayTask(ctx, &datav1.CreateDlqReplayTaskRequest{})
	require.ErrorIs(t, err, errorx.InvalidField("", ""))
	_, err = s.CreateDlqReplayTask(ctx, &datav1.CreateDlqReplayTaskRequest{DlqReplayTask: &datav1.DlqReplayTask{
		Consumer: "dlqConsumers/iam.iam-audit", MessageStartTime: &timestamppb.Timestamp{Nanos: -1},
	}})
	require.ErrorIs(t, err, errorx.InvalidField("", ""))
}

func TestDLQTaskRepresentation(t *testing.T) {
	start := time.Unix(123, 0)
	task := &dlq.Task{
		ID: idgen.New(), State: "failed", CreatedAt: start, StartTime: &start, EndTime: &start,
		ErrorStatus: []byte(`{"code":14,"message":"unavailable"}`),
		Checkpoint:  dlq.Checkpoint{Planned: []dlq.Replay{{Sequence: 2, N: 1}}},
		Params:      dlq.Params{Consumer: "iam.iam-audit", Start: &start, Total: 2},
	}
	out, err := DLQTaskResource(task)
	require.NoError(t, err)
	require.Equal(t, datav1.DlqReplayTask_STATE_FAILED, out.GetState())
	require.Equal(t, int64(1), out.GetResult().GetUnconfirmedCount())
	require.Equal(t, int32(14), out.GetError().GetCode())
	require.Equal(t, start.Unix(), out.GetMessageStartTime().GetSeconds())
	task.ErrorStatus = []byte("broken")
	_, err = DLQTaskResource(task)
	require.Error(t, err)
}

func FuzzDLQCursor(f *testing.F) {
	f.Add("1", "consumer = \"dlqConsumers/iam.iam-audit\"")
	f.Add("0", "*")
	f.Add("18446744073709551616", "")
	f.Fuzz(func(t *testing.T, raw, filter string) {
		seq, err := dlqCursor(pagination.Position{Keyset: []string{raw}}, "signed")
		if err == nil {
			require.Positive(t, seq)
		}
		_, err = dlqCursor(pagination.Position{Keyset: []string{raw, raw}}, "signed")
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
		c, err := dlqConsumerFilter(filter)
		if err == nil && c != "" {
			require.NotContains(t, c, "*")
			require.NotContains(t, c, ">")
		}
	})
}
