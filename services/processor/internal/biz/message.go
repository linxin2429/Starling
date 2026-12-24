package biz

import (
	"crypto/sha256"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
)

// messageSet 把去重、追踪与应答所需的字段分开。首个带 id 的元素可能是设备应答，
// 此时追踪和去重取它，应答设备仍须取首个带 id 的请求。
type messageSet struct {
	messages                  []packet
	id, method                string
	replyID, replyMethod      string
	wantAck, encode, tooLarge bool
	preset                    verdict
}

func (ms *messageSet) remember(m packet) {
	if ms.id == "" && (m.id != "" || len(ms.messages) == 0) {
		ms.id, ms.method = m.id, m.method
	}
	if m.isReply {
		return
	}
	if !m.request.NoReply {
		ms.wantAck = true
	}
	if ms.replyID == "" && m.id != "" {
		ms.replyID, ms.replyMethod = m.id, m.method
	}
}

func prepare(e Envelope, r route, p Product, missing bool, output ScriptOutput) messageSet {
	if r.op == reject {
		v := failure(alink.CodeForbidden)
		if !e.Simulated && !e.InvalidSource {
			v.reason = "topic_forbidden"
		}
		return messageSet{preset: v}
	}
	if missing {
		return unavailable(e, r, alink.CodeNotFound)
	}
	switch r.op {
	case raw:
		if output.Code != alink.CodeOK {
			v := verdict{code: output.Code, reason: output.Reason}
			return messageSet{wantAck: true, preset: v}
		}
		return decodeRaw(e, r, output.Data)
	case custom:
		ev := baseEvent(e)
		ev.Raw = &Raw{Topic: e.Topic, Payload: e.Payload, Code: output.Code}
		code := output.Code
		if code == alink.CodeOK {
			ev.Raw.ContentJSON = string(output.Data)
		}
		if code == 0 {
			code = alink.CodeOK
		}
		return messageSet{preset: verdict{events: []Event{ev}, code: code, reason: output.Reason}}
	case unsupported:
		code := alink.CodeUnsupported
		if r.info.Kind == topic.KindLogPost && !p.Config.DeviceLog {
			code = alink.CodePreconditionFailed
		}
		return unavailable(e, r, code)
	default:
		m := parsePacket(r.info, e.Payload)
		ms := messageSet{}
		ms.remember(m)
		ms.messages = []packet{m}
		return ms
	}
}

func unavailable(e Envelope, r route, code alink.Code) messageSet {
	ms := messageSet{preset: failure(code)}
	if r.op == raw {
		ms.wantAck = true
		return ms
	}
	if r.op != custom {
		ms.remember(parsePacket(r.info, e.Payload))
	}
	return ms
}

func (ms *messageSet) dedup(e Envelope) (DedupKey, bool) {
	if e.Simulated || ms.id == "" || ms.tooLarge {
		return DedupKey{}, false
	}
	h := sha256.New()
	h.Write([]byte(ms.method))
	h.Write([]byte{0})
	h.Write([]byte(ms.id))
	h.Write([]byte{0})
	h.Write(e.Payload)
	var buf [sha256.Size]byte
	return DedupKey{
		TenantID: e.TenantID, DeviceID: e.DeviceID, Bucket: e.ReceiveTime.Unix() / 300,
		Digest: [8]byte(h.Sum(buf[:0])), Source: [2]byte(e.MID[14:]),
	}, true
}

// outcome 中 code 供追踪，ack.code 只聚合要求应答的请求。命中去重时两者都取首次记录。
type outcome struct {
	verdict
	ack            verdict
	duplicate, own bool
	latency        time.Duration
}

func (ms *messageSet) decide(e Envelope, p Product) outcome {
	if ms.preset.code != 0 {
		return outcome{verdict: ms.preset, ack: ms.preset}
	}
	if ms.tooLarge {
		v := failure(alink.CodeTooLarge)
		return outcome{verdict: v, ack: v}
	}
	out := outcome{verdict: verdict{code: alink.CodeOK}, ack: verdict{code: alink.CodeOK}}
	for i := range ms.messages {
		m := &ms.messages[i]
		v := normalize(e, p, m)
		out.add(v, !m.isReply && !m.request.NoReply)
		if v.err != nil {
			break
		}
	}
	var seq uint32
	for i := range out.events {
		out.events[i].MID = idgen.Derive(e.MID, seq)
		seq++
	}
	return out
}

func (out *outcome) add(v verdict, ack bool) {
	if out.code == alink.CodeOK || v.code == alink.CodeForbidden {
		out.code, out.reason = v.code, v.reason
	}
	out.events = append(out.events, v.events...)
	out.recheck = out.recheck || v.recheck
	out.err = v.err
	out.droppedEvents += v.droppedEvents
	out.droppedProperties += v.droppedProperties
	out.dropped = appendDropped(out.dropped, v.dropped)
	if ack {
		if out.ack.code == alink.CodeOK && v.code != alink.CodeOK {
			out.ack.code, out.ack.reason, out.ack.identifier = v.code, v.reason, v.identifier
		}
		out.ack.dropped = appendDropped(out.ack.dropped, v.dropped)
	}
}

func appendDropped(dst, src []string) []string {
	return append(dst, src[:min(len(src), maxPoints-len(dst))]...)
}

func (out *outcome) savedCode(ms *messageSet) alink.Code {
	if ms.wantAck {
		return out.ack.code
	}
	return out.code
}

func duplicate(code alink.Code, own bool) outcome {
	v := verdict{code: code}
	if code != alink.CodeOK {
		v = failure(code)
	}
	return outcome{verdict: v, ack: v, duplicate: !own, own: own}
}
