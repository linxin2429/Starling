package biz

import (
	"errors"
	"strings"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
)

type operation uint8

const (
	reject operation = iota
	post
	response
	unsupported
	raw
	custom
)

// route 限定后续能发生的副作用。拒绝报文不解析脚本，也不向其指定的 Topic 应答。
type route struct {
	op     operation
	info   topic.Info
	target string
	script bool
}

// PlainReport 只允许路由本身已确定无需脚本的普通上报。
func (e *Envelope) PlainReport() bool {
	return e.Kind == Publish && !e.Retry && !e.Simulated && classify(*e).op == post
}

func classify(e Envelope) route {
	if e.InvalidSource {
		return route{}
	}
	info, err := topic.Classify(e.Topic)
	if err != nil || info.ProductKey != e.ProductKey || info.DeviceName != e.DeviceName {
		return route{}
	}
	return match(info, e.Simulated)
}

func match(info topic.Info, simulated bool) route {
	r := route{info: info, target: info.ReplyTopic()}
	if info.Kind == topic.KindUser {
		r.op = custom
		return r
	}
	if info.Direction != topic.DirectionUp {
		return route{}
	}
	switch info.Kind {
	case topic.KindPropertyPost, topic.KindEventPost, topic.KindBatchPost:
		r.op = post
	case topic.KindPropertySet, topic.KindPropertyGet, topic.KindService:
		r.op = response
	case topic.KindUpRaw, topic.KindDownRaw:
		r.op, r.script = raw, true
	case topic.KindNTP, topic.KindOTAProgress, topic.KindOTAInform:
		r.op, r.target = unsupported, ""
	case topic.KindRegister, topic.KindCombineLogin, topic.KindCombineLogout,
		topic.KindCombineBatchLogin, topic.KindCombineBatchLogout:
		return route{}
	default:
		r.op = unsupported
	}
	if simulated && r.op != post && info.Kind != topic.KindUpRaw {
		return route{}
	}
	return r
}

func (r route) permitted(p Product, simulated bool) route {
	if r.op != custom {
		return r
	}
	enabled, match := p.Config.Publishers[r.info.Path]
	if simulated && !match {
		return route{}
	}
	r.script = enabled
	return r
}

// packet 是一个标准请求或应答。正常 JSON Topic 仅一个，脚本可解码出多个。
type packet struct {
	kind                   topic.Kind
	id, method, identifier string
	request                alink.Request
	reply                  alink.Reply
	isReply                bool
	invalid                alink.Code
	mismatch               bool
}

func parsePacket(info topic.Info, body []byte) packet {
	msg := packet{kind: info.Kind, method: info.Method, identifier: info.Identifier, isReply: info.Reply}
	var err error
	var actual string
	if info.Reply {
		msg.reply, err = alink.ParseReply(body)
		actual, msg.id = msg.reply.Method, msg.reply.ID
	} else {
		msg.request, err = alink.ParseRequest(body)
		actual, msg.id = msg.request.Method, msg.request.ID
	}
	switch {
	case err != nil:
		msg.invalid = parseCode(err)
	case msg.id == "":
		msg.invalid = alink.CodeBadRequest
	case actual != "" && actual != info.Method:
		msg.invalid, msg.mismatch = alink.CodeBadRequest, true
	}
	return msg
}

func parseCode(err error) alink.Code {
	if e, ok := errors.AsType[*alink.Error](err); ok {
		return e.Code
	}
	return alink.CodeBadRequest
}

// methodInfo 复用 Topic 规则，避免透传入口绕过服务标识符的语法校验。
func methodInfo(method string) (topic.Info, bool) {
	const prefix = "/sys/Product1/device1/"
	switch method {
	case "ota.device.inform", "ota.device.progress", "ota.device.upgrade",
		"combine.login", "combine.logout", "combine.batch_login", "combine.batch_logout",
		"shadow.update", "shadow.get", "register.request", "ntp.request", "ntp.response":
		return topic.Info{}, true
	}
	if strings.ContainsAny(method, "/+#") {
		return topic.Info{}, false
	}
	info, err := topic.Classify(prefix + strings.ReplaceAll(method, ".", "/"))
	return info, err == nil && !info.Reply && info.Method == method
}
