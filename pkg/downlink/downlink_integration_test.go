//go:build integration

package downlink

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestRealNATS(t *testing.T) {
	url := mqtest.StartNATS(t)
	connector := connect(t, url)
	sender := NewClient(connect(t, url), ClientOptions{Service: "command"})
	processor := NewClient(connect(t, url), ClientOptions{Service: "processor"})
	device := NewClient(connect(t, url), ClientOptions{Service: "device"})
	seen := make(chan string, 3)
	sub := serve(t, connector, testNode, func(ctx context.Context, msg *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck {
		seen <- Source(ctx) + "/" + msg.Mid
		if !wantAck {
			return nil
		}
		if msg.Kind == eventv1.DownlinkKind_DOWNLINK_KIND_NOTIFY {
			return &eventv1.DeliveryAck{Result: written}
		}
		if msg.DeviceId == "" {
			return &eventv1.DeliveryAck{Result: written, RecipientCount: 12}
		}
		return &eventv1.DeliveryAck{Result: eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION}
	}, ServeOptions{})

	reply, cmd, fanout := message(systemReply), message(command), message(broadcast)
	require.NoError(t, processor.Reply(t.Context(), testNode, reply))
	require.Equal(t, "processor/"+reply.Mid, receive(t, seen))
	ack, err := sender.Send(t.Context(), testNode, cmd)
	require.NoError(t, err)
	require.Equal(t, "command/"+cmd.Mid, receive(t, seen))
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, ack.Result)
	results := sender.Broadcast(t.Context(), []string{testNode, "missing"}, fanout)
	require.Equal(t, "command/"+fanout.Mid, receive(t, seen))
	require.NoError(t, results[0].Err)
	require.EqualValues(t, 12, results[0].Ack.RecipientCount)
	require.ErrorIs(t, results[1].Err, ErrNoResponders)
	_, err = device.Send(t.Context(), testNode, cmd)
	require.ErrorIs(t, err, ErrInvalidMessage)
	notice := message(command)
	notice.Kind = eventv1.DownlinkKind_DOWNLINK_KIND_NOTIFY
	notice.Topic = "/sys/ABCD1234/device0/thing/topo/change"
	ack, err = device.Send(t.Context(), testNode, notice)
	require.NoError(t, err)
	require.Equal(t, "device/"+notice.Mid, receive(t, seen))
	require.Equal(t, written, ack.GetResult())
	require.NoError(t, sub.Drain(t.Context()))
	_, err = sender.Send(t.Context(), testNode, cmd)
	require.ErrorIs(t, err, ErrNoResponders)
}
