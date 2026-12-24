package session

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestUplinkAndDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, w := f.online(t)
		require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)
		require.True(t, l.CanPublish("up") && l.CanSubscribe("down"))
		require.True(t, l.CanAcknowledge())
		for _, tt := range []struct {
			qos     byte
			problem biz.Reason
			result  biz.Result
		}{
			{0, "", biz.Committed},
			{1, "", biz.Committed},
			{2, "", biz.Committed},
			{1, biz.ACLDenied, biz.Denied},
			{2, biz.TopicTooLong, biz.Malformed},
			{0, biz.UserPropertyTooLarge, biz.Malformed},
		} {
			done := make(chan biz.Ack, 1)
			m := &biz.Message{QoS: tt.qos, Received: f.clk.Now(), Topic: "up", Payload: []byte("test"), Problem: tt.problem}
			ack := l.Publish(m, func(a biz.Ack) { done <- a })
			if tt.qos == 2 {
				require.NotNil(t, ack.Finish)
				ack.Finish()
			} else {
				require.Nil(t, ack.Finish)
			}
			if tt.qos == 1 {
				require.Equal(t, biz.Queued, ack.Result)
				ack = <-done
			}
			if tt.problem != "" {
				require.Equal(t, tt.result, ack.Result)
				continue
			}
			if tt.qos == 0 {
				require.Equal(t, biz.Queued, ack.Result)
			} else {
				require.Equal(t, tt.result, ack.Result)
			}
			e := <-f.events
			require.Equal(t, biz.PublishEvent, e.Kind)
			require.Equal(t, *m, e.Message)
		}
		out := &biz.Outbound{Topic: "down", QoS: 1, MID: idgen.New()}
		require.Equal(t, biz.Written, l.Deliver(out, true).Result)
		require.Equal(t, biz.Limited, l.Deliver(out, true).Result)
		require.Equal(t, biz.Written, l.Deliver(out, false).Result)
		require.Len(t, w.output, 2)
		l.Delivered(out.MID, out.Topic)
		e := <-f.events
		require.Equal(t, biz.DeliveredEvent, e.Kind)
		require.Equal(t, out.MID, e.DownlinkID)
		require.Equal(t, out.Topic, e.Message.Topic)
		w.Disconnect(biz.Disconnect)
		synctest.Wait()
		l.Delivered(out.MID, out.Topic)
		require.Len(t, f.events, 1)
		require.Equal(t, biz.DisconnectEvent, (<-f.events).Kind)
	})
}

func TestGatewayResponseAndWill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.device.Gateway = true
		const name = "/ext/session/a1B2c3D4e5F/dev-0001/combine/login"
		f.spec.Will = &biz.Message{Topic: name, QoS: 1}
		f.spec.WillRetainIgnored = true
		l, w := f.online(t)
		require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)
		require.Equal(t, "will_retain_ignored", (<-f.traces).Detail)
		result := l.Publish(&biz.Message{Topic: name, QoS: 2, Payload: []byte(`{"id":"hello","method":"combine.login","params":{}}`)}, nil)
		require.Equal(t, biz.Unsupported, result.Result)
		require.NotNil(t, result.Finish)
		result.Finish()
		reply := <-w.output
		require.Equal(t, name+"_reply", reply.Topic)
		parsed, err := alink.ParseReply(reply.Payload)
		require.NoError(t, err)
		require.EqualValues(t, 501, parsed.Code)
		require.Equal(t, "hello", parsed.ID)
		require.Empty(t, f.events)
		l.Closed(biz.KeepaliveTimeout, true, 0x8d)
		synctest.Wait()
		require.Len(t, f.events, 1)
		require.Equal(t, biz.KeepaliveTimeout, (<-f.events).Reason)

		f.spec.Will = &biz.Message{Topic: "test", QoS: 1, Properties: map[string]string{"user": "value"}}
		l, _ = f.online(t)
		<-f.events
		l.Closed(biz.ConnectionLost, true, 0)
		synctest.Wait()
		will, offline := <-f.events, <-f.events
		require.Equal(t, biz.PublishEvent, will.Kind)
		require.Equal(t, "1", will.Message.Properties["mqtt.will"])
		require.NotContains(t, f.spec.Will.Properties, "mqtt.will")
		require.Equal(t, biz.ConnectionLost, offline.Reason)
		require.Equal(t, will.Message.Received, offline.Message.Received)
	})
}

func TestDisjointRejectionWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, w := f.online(t)
		large := &biz.Message{Topic: "up", Payload: make([]byte, 1001)}
		for range 100 {
			l.SubscriptionRejected("$share/x/#", biz.SharedSubscription)
			require.Equal(t, biz.RateLimited, l.Publish(large, nil).Result)
		}
		require.True(t, l.Ready())
		l.SubscriptionRejected("#", biz.ACLDenied)
		synctest.Wait()
		require.True(t, w.Closed())
		require.Equal(t, biz.ProtocolError, l.Closing())
		require.Zero(t, f.banCount.Load())
		l, w = f.online(t)
		for range 101 {
			l.Publish(large, nil)
		}
		synctest.Wait()
		require.True(t, w.Closed())
		require.Equal(t, biz.TooFrequent, l.Closing())
		require.EqualValues(t, 1, f.banCount.Load())
	})
}

func FuzzCombineReply(f *testing.F) {
	for _, seed := range []string{
		`{"id":"edge-04","method":"combine.login","params":{}}`,
		`{"id":"1","params":[]}`, `{"id":"abcdef","id":1}`, `{"id":"invalid\u0000"}`, ``,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		out, missing, err := combineReply(body)
		require.NoError(t, err)
		reply, err := alink.ParseReply(out)
		require.NoError(t, err)
		require.Equal(t, alink.CodeUnsupported, reply.Code)
		require.Equal(t, missing, reply.ID == "")
		require.LessOrEqual(t, len(out), alink.MaxIDBytes+100, "应答不能反射请求正文")
		in, parseErr := alink.ParseRequest(body)
		if parseErr == nil || in.ID != "" {
			require.Equal(t, in.ID, reply.ID)
		}
	})
}
