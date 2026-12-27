package push

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
)

func TestConnectorRecovery(t *testing.T) {
	lease := time.Unix(1800000000, 0)
	for _, tc := range []struct {
		name    string
		delay   time.Duration
		reason  string
		wantErr string
	}{
		{"按时", time.Minute, "node_down", ""},
		{"超时", time.Minute + time.Millisecond, "node_down", "及时"},
		{"原因不符", time.Second, "disconnect", "原因"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tracker statusTracker
			source := func(id string, epoch int64, state eventv1.ConnectivityState) {
				tracker.source(&eventv1.DeviceEvent{
					DeviceId: id, ReceiveTime: timestamppb.New(lease),
					Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
						Epoch: epoch, State: state, Reason: "node_down",
					}},
				})
			}
			observe := func(id string, epoch int64, state devicev1.DeviceConnectivity_State, reason string, delay time.Duration) {
				tracker.arrived(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Status{Status: &pushv1.StatusUpdate{
					Device: "devices/" + id, Epoch: epoch, State: state, Reason: reason,
				}}}, lease.Add(delay))
			}
			tracker.start()
			require.Error(t, tracker.check())
			source("a", 2, eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE)
			source("a", 1, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE)
			observe("a", 2, devicev1.DeviceConnectivity_STATE_ONLINE, "", time.Second)
			observe("a", 1, devicev1.DeviceConnectivity_STATE_OFFLINE, "node_down", time.Minute)
			source("b", 2, eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE)
			observe("b", 1, devicev1.DeviceConnectivity_STATE_OFFLINE, "node_down", time.Second)
			require.ErrorContains(t, tracker.check(), "不符")
			observe("b", 2, devicev1.DeviceConnectivity_STATE_OFFLINE, tc.reason, tc.delay)
			if tc.wantErr == "" {
				require.NoError(t, tracker.check())
			} else {
				require.ErrorContains(t, tracker.check(), tc.wantErr)
			}
		})
	}
}
