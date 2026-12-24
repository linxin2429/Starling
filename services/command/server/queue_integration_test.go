//go:build integration

package server

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func (e *stack) orderedResend(t *testing.T) {
	for n, mode := range []string{"intact", "partially lost", "flushed"} {
		t.Run(mode, func(t *testing.T) {
			ctx := e.user(t)
			queue := "iot:cq:" + idgen.Compact(e.tenant) + ":{" + idgen.Compact(e.device) + "}"
			mids := make([]string, 0, 100)
			for i := range 100 {
				c, err := e.commands.SendDeviceMessage(ctx, &commandv1.SendDeviceMessageRequest{
					Device: "devices/" + e.device.String(), Path: "ctrl/batch", Qos: new(int32(0)), Payload: []byte(strconv.Itoa(i)),
				})
				require.NoError(t, err)
				require.Equal(t, commandv1.Command_STATE_QUEUED, c.GetState())
				require.False(t, c.GetDeliveryUnconfirmed())
				mids = append(mids, strings.TrimPrefix(c.GetName(), "commands/"))
			}
			length, err := e.vk.ZCard(ctx, queue).Result()
			require.NoError(t, err)
			require.Equal(t, int64(100), length)
			switch mode {
			case "partially lost":
				n, err := e.vk.ZRemRangeByRank(ctx, queue, 3, 74).Result()
				require.NoError(t, err)
				require.Equal(t, int64(72), n)
			case "flushed":
				require.NoError(t, e.vk.FlushAll(ctx).Err())
			}
			e.drainQueue(t, mids, int64(n)+60)
			require.Eventually(t, func() bool {
				left, err := e.vk.ZCard(ctx, queue).Result()
				return err == nil && left == 0
			}, 5*time.Second, 20*time.Millisecond)
		})
	}
}

// 替身按登记结果逐批投递定时器，核对首批延迟、每轮上限、续批键和续批间隔。
func (e *stack) drainQueue(t *testing.T, mids []string, epoch int64) {
	t.Helper()
	ctx := e.user(t)
	received := make(chan *eventv1.DownlinkMessage, len(mids)+1)
	e.serve(t, node, func(_ context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		received <- msg
		return written()
	})
	e.connect(t, epoch)
	start := clock.Real().Now()
	require.NoError(t, e.event(ctx, mq.EventTypeStatus, mq.CETypeStatusChanged, &eventv1.DeviceEvent{
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
		Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
			Epoch: epoch, State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE,
		}},
	}))
	for i := range mids {
		if i%5 == 0 {
			key, delay := e.device.String(), 5*time.Second
			if i > 0 {
				key, delay = key+"."+mids[i], time.Second
			}
			spec := e.scheduler.findVersion(t, biz.TimerResend, key, epoch)
			require.False(t, spec.GetFireTime().AsTime().Before(start.Add(delay)))
			require.Empty(t, received)
			start = clock.Real().Now()
			e.fired(t, spec)
		}
		select {
		case msg := <-received:
			require.Equal(t, mids[i], msg.GetMid())
			require.Equal(t, strconv.Itoa(i), string(msg.GetPayload()))
		case <-time.After(8 * time.Second):
			t.Fatalf("缺少第 %d 条补发", i+1)
		}
	}
	e.wait(t, "commands/"+mids[len(mids)-1], commandv1.Command_STATE_SUCCEEDED)
	require.Empty(t, received)
}
