package biz

import (
	"encoding/json/v2"
	"fmt"
	"strings"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
)

func (ms *messageSet) expectsReply(e Envelope, r route) bool {
	return ms.wantAck && r.target != "" && !e.Simulated && !e.Will && e.Node != "" && e.ConnectionID != ""
}

func (ms *messageSet) reply(e Envelope, r route, out outcome) (Reply, error) {
	res := alink.Reply{ID: ms.replyID, Code: out.ack.code, Msg: replyMessage(out.ack)}
	switch {
	case r.info.Kind == topic.KindShadowUpdate:
		res.Method = "reply"
	case ms.encode:
		res.Method = ms.replyMethod
	}
	if len(out.ack.dropped) > 0 {
		b, err := json.Marshal(struct {
			Dropped []string `json:"dropped"`
		}{Dropped: out.ack.dropped})
		if err != nil {
			return Reply{}, fmt.Errorf("%w: 编码丢弃清单", ErrEventInvalid)
		}
		res.Data = b
	}
	body, err := alink.EncodeReply(res)
	if err != nil {
		return Reply{}, fmt.Errorf("%w: 编码系统应答", ErrEventInvalid)
	}
	return Reply{
		Identity: e.Identity, Node: e.Node, ConnectionID: e.ConnectionID,
		Topic: r.target, Payload: body, TraceParent: e.TraceParent,
	}, nil
}

func replyMessage(v verdict) string {
	if v.code == alink.CodeOK {
		return "success"
	}
	msg := strings.ReplaceAll(v.reason, "_", " ")
	if v.identifier != "" {
		msg += ": " + v.identifier
	}
	return msg
}

func (ms *messageSet) trace(e Envelope, p Product, out outcome) MessageTrace {
	tr := MessageTrace{
		Identity: e.Identity, MID: e.MID, ReceiveTime: e.ReceiveTime, Topic: e.Topic, Node: e.Node,
		Method: ms.method, ID: ms.id, TraceParent: e.TraceParent, Protocol: e.Protocol, QoS: e.QoS,
		PayloadSize: len(e.Payload), EventCount: len(out.events), Code: out.code, Reason: out.reason,
		Dropped: out.dropped, Latency: out.latency, Simulated: e.Simulated, Duplicate: out.duplicate,
	}
	if p.Config.Debug || out.code != alink.CodeOK {
		tr.Payload = e.Payload[:min(len(e.Payload), 16<<10)]
	}
	return tr
}
