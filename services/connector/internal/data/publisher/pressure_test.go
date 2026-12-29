package publisher

import (
	"testing"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func BenchmarkUplinkEncoding(b *testing.B) {
	s := biz.Session{
		ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001",
		DeviceID: idgen.New(), ProductID: idgen.New(), TenantID: idgen.New(),
		Node: "node-1", Epoch: 1201, MQTTVersion: "5", RemoteAddr: "127.0.0.1:10001",
	}
	p := New(nil, 8, nil, nil)
	payload := make([]byte, 256)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		e := biz.NewEnvelope(s, biz.PublishEvent, time.Now())
		e.Message.Topic = "/sys/a1B2c3D4e5F/dev-0001/thing/event/property/post"
		e.Message.Payload = payload
		e.Message.QoS = 1
		event := &mq.Event{
			ID: e.ID, Tenant: s.TenantID, Time: e.Message.Received, Subject: mq.UplinkSubject(p.Partition(s.DeviceID)),
			Type: mq.CETypeUplinkReceived, Payload: envelope(e),
		}
		if err := validate(event.Payload); err != nil {
			b.Fatal(err)
		}
		if msg, err := p.builder.Build(ctx, event); err != nil || len(msg.Data) < len(payload) {
			b.Fatal("上行编码失败", err)
		}
	}
}
