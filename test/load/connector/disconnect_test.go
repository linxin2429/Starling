package connector

import (
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func TestWatchDisconnects(t *testing.T) {
	const node, reason = "connector-1-test", "node_drain"
	ds := []Device{{ProductKey: "product", Name: "dev1"}, {ProductKey: "product", Name: "dev2"}}
	message := func(i int) *nats.Msg {
		mid := idgen.New().String()
		msg := nats.NewMsg(mq.UplinkSubject(i))
		msg.Header.Set(mq.HeaderID, mid)
		msg.Header.Set(nats.MsgIdHdr, mid)
		data, err := proto.Marshal(&eventv1.UplinkEnvelope{
			Node: node, Reason: reason, Kind: eventv1.UplinkKind_UPLINK_KIND_DISCONNECT, Epoch: 1,
			ProductKey: ds[i].ProductKey, DeviceName: ds[i].Name, Mid: mid,
		})
		require.NoError(t, err)
		msg.Data = data
		return msg
	}
	first, second := message(0), message(1)
	watch := newDisconnects(node, reason, ds)
	watch.receive(first)
	watch.receive(first)
	require.ErrorContains(t, watch.Check(), "缺少 1")
	watch.receive(second)
	require.NoError(t, watch.Check())
	watch.receive(message(0))
	require.NoError(t, watch.Check())
	var changed eventv1.UplinkEnvelope
	require.NoError(t, proto.Unmarshal(first.Data, &changed))
	changed.Epoch = 2
	data, err := proto.Marshal(&changed)
	require.NoError(t, err)
	watch.receive(&nats.Msg{Data: data, Header: first.Header})
	require.ErrorContains(t, watch.Check(), "多个不同")
	bad := message(0)
	bad.Header.Del(nats.MsgIdHdr)
	for _, tc := range []struct {
		node, reason string
		devices      []Device
		message      *nats.Msg
		want         string
	}{
		{"other", reason, ds, first, "缺少 2"},
		{node, "node_down", ds, first, "下线原因"},
		{node, reason, ds[1:], first, "未登记"},
		{node, reason, ds, bad, "无效"},
		{node, reason, ds, &nats.Msg{Data: []byte{0xff}}, ""},
	} {
		w := newDisconnects(tc.node, tc.reason, tc.devices)
		w.receive(tc.message)
		w.receive(second)
		require.ErrorContains(t, w.Check(), tc.want)
	}
}

func TestBusRejectsNonLoad(t *testing.T) {
	t.Setenv("IOT_TEST_SUITE", "daily")
	_, err := Bus()
	require.Error(t, err)
	t.Setenv("IOT_TEST_SUITE", "load")
	t.Setenv("IOT_NATS_PORT", "0")
	_, err = Bus()
	require.Error(t, err)
}
