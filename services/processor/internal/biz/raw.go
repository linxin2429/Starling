package biz

import (
	"bytes"
	"encoding/json/jsontext"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
)

// decodeRaw 限制产出放大倍数。超额后只收集应答所需的元数据，不再保留其余元素。
func decodeRaw(e Envelope, r route, payload jsontext.Value) messageSet {
	payload = bytes.TrimSpace(payload)
	if len(payload) > alink.MaxPayloadBytes || !payload.IsValid() {
		return invalidScript()
	}
	ms := messageSet{encode: true}
	var total int
	add := func(v jsontext.Value) {
		msg := decodedPacket(e, r, v)
		ms.remember(msg)
		if !ms.tooLarge {
			total += msg.weight()
			if total > maxPoints {
				ms.tooLarge = true
				ms.messages = nil
			} else {
				ms.messages = append(ms.messages, msg)
			}
		}
	}
	switch payload.Kind() {
	case '{':
		add(payload)
	case '[':
		for _, v := range members(payload) {
			add(v)
			if ms.tooLarge && ms.wantAck && ms.replyID != "" {
				break
			}
		}
	default:
		return invalidScript()
	}
	if ms.tooLarge {
		ms.method, ms.id = "", ""
	}
	return ms
}

func invalidScript() messageSet {
	return messageSet{wantAck: true, preset: failure(alink.CodeScriptFailed)}
}

// decodedPacket 先检查模拟信封中的应答标记，避免非法应答走降级的请求路径。
func decodedPacket(e Envelope, r route, v jsontext.Value) packet {
	got, err := alink.ParseDecoded(v)
	if err != nil {
		reply := hasCode(v)
		switch {
		case e.Simulated && reply:
			return packet{isReply: true, invalid: alink.CodeForbidden}
		case r.info.Kind == topic.KindDownRaw && !reply:
			return packet{isReply: true, invalid: alink.CodeScriptFailed}
		case reply:
			return packet{isReply: true, invalid: parseCode(err)}
		default:
			// ParseDecoded 失败时没有返回半成品。错误应答仍应保留可取得的 id 并遵守 sys.ack。
			req, _ := alink.ParseRequest(v)
			return packet{request: req, id: req.ID, method: req.Method, invalid: parseCode(err)}
		}
	}
	var msg packet
	if got.Reply != nil {
		msg.reply, msg.isReply = *got.Reply, true
		msg.id, msg.method = msg.reply.ID, msg.reply.Method
		if e.Simulated {
			msg.invalid = alink.CodeForbidden
			return msg
		}
	} else {
		msg.request = *got.Request
		msg.id, msg.method = msg.request.ID, msg.request.Method
		if r.info.Kind == topic.KindDownRaw {
			msg.isReply, msg.invalid = true, alink.CodeScriptFailed
			return msg
		}
	}
	info, known := methodInfo(msg.method)
	msg.kind, msg.identifier = info.Kind, info.Identifier
	msg.invalid = elementCode(info.Kind, known, msg.isReply)
	return msg
}

func hasCode(v jsontext.Value) bool {
	for key := range members(v) {
		if key == "code" {
			return true
		}
	}
	return false
}

func elementCode(kind topic.Kind, known, reply bool) alink.Code {
	switch {
	case !known || kind == topic.KindHistoryPost || kind == topic.KindPackPost:
		return alink.CodeUnsupported
	case reply && (kind == topic.KindPropertySet || kind == topic.KindPropertyGet || kind == topic.KindService):
		return 0
	case !reply && (kind == topic.KindPropertyPost || kind == topic.KindEventPost || kind == topic.KindBatchPost):
		return 0
	default:
		return alink.CodeBadRequest
	}
}

func (m *packet) weight() int {
	switch {
	case m.kind == topic.KindPropertyGet && m.isReply:
		return 2
	case m.kind == topic.KindPropertyPost:
		n := 0
		for range members(m.request.Params) {
			n++
			if n > maxPoints {
				break
			}
		}
		return max(n, 1)
	case m.kind == topic.KindBatchPost:
		points, _ := visitBatch(m.request.Params)
		return max(len(points), 1)
	default:
		return 1
	}
}
