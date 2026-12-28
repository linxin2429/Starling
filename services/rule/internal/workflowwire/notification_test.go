package workflowwire

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func uid() string { return idgen.New().String() }
func stamp() *timestamppb.Timestamp {
	return timestamppb.New(time.Date(2026, time.December, 15, 23, 12, 0, 0, time.UTC))
}

func TestNotificationStates(t *testing.T) {
	a := uid()
	d := &notifyv1.DeliveryChanged{
		NotificationId: uid(), Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE, ActionId: a, BusinessKey: a,
		RouteId: uid(), RouteRevision: 1, Revision: 3, UpdatedAt: stamp(),
		Counts: &notifyv1.DeliveryCounts{Total: 1, Accepted: 1, EverAccepted: 1},
	}
	for status, want := range map[string]string{
		"QUEUED": wf.Waiting, "PROCESSING": wf.Waiting, "ACCEPTED": wf.Succeeded, "DELIVERED": wf.Succeeded,
		"SUPPRESSED": wf.Skipped, "UNKNOWN": wf.Unknown, "PARTIAL": wf.Partial, "FAILED": wf.Failed,
	} {
		d.State = notifyv1.NotificationState(notifyv1.NotificationState_value["NOTIFICATION_STATE_"+status])
		result, err := Notification(d)
		require.NoError(t, err)
		require.Equal(t, want, result.Status)
	}
	d.State = notifyv1.NotificationState_NOTIFICATION_STATE_ACCEPTED
	d.ReceiptPending = 1
	d.DeliveryCapable = true
	result, err := Notification(d)
	require.NoError(t, err)
	require.Equal(t, wf.Accepted, result.Status)
	require.False(t, result.AcceptedAt.IsZero())
	require.True(t, result.CompletedAt.IsZero())
	d.Counts.Suppressed = -1
	_, err = Notification(d)
	require.Error(t, err)
	d.Counts.Total = -1
	_, err = Notification(d)
	require.Error(t, err)
	d.BusinessKey = uid()
	_, err = Notification(d)
	require.Error(t, err)
}
