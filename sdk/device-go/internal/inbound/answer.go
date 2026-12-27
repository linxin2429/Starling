package inbound

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
)

const (
	failed      alink.Code = 10000
	interrupted alink.Code = 10001
	oversized   alink.Code = 10002
)

type result struct {
	code alink.Code
	msg  string
	data any
}

func (r *Router) execute(ctx context.Context, c *request) {
	if r.stopped.Load() {
		r.answer(ctx, c, result{code: alink.CodeTooManyRequests}, false)
		return
	}
	run, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	done := make(chan result, 1)
	go func() { done <- r.call(run, c) }()
	select {
	case res := <-done:
		if errors.Is(run.Err(), context.DeadlineExceeded) {
			res = result{code: alink.CodeTimeout}
		}
		r.answer(ctx, c, res, true)
	case <-run.Done():
		if errors.Is(run.Err(), context.DeadlineExceeded) {
			r.answer(ctx, c, result{code: alink.CodeTimeout}, true)
			// 即使 504 已发出，后续串行操作也不能与原处理函数交错。
			<-done
		} else {
			// 收尾时限只取消上下文，仍以处理函数的实际返回值为准。
			r.answer(ctx, c, <-done, true)
		}
	}
}

func (r *Router) call(ctx context.Context, c *request) result {
	v, err := c.invoke(ctx)
	if err == nil {
		return result{code: alink.CodeOK, data: v}
	}
	if f, ok := errors.AsType[*Failure](err); ok {
		return result{code: f.Code, msg: f.Message}
	}
	// 用户错误可能拼入原始报文或密钥，日志只记录方法、请求编号和错误码。
	if r.Logger != nil {
		r.Logger.WarnContext(ctx, "设备处理失败", "method", c.Method, "id", c.id, "code", failed)
	}
	return result{code: failed}
}

func (r *Router) answer(ctx context.Context, c *request, res result, executed bool) {
	var data []byte
	var code alink.Code
	if c.Kind == topic.KindDownRaw {
		data, code = r.rawReply(c, res)
	} else {
		data, code = r.jsonReply(c, res)
	}
	if c.record {
		evicted, err := r.Store.Complete(context.WithoutCancel(ctx), c.key(), data, c.durable)
		if err != nil {
			r.storageError(c, err)
		}
		if f := r.Hooks.DedupEvicted; f != nil {
			for _, k := range evicted {
				f(k.Method, k.ID)
			}
		}
	}
	r.emit(c, data, code, executed)
}

func (r *Router) emit(c *request, data []byte, code alink.Code, executed bool) {
	replied := false
	if len(data) > 0 {
		replied = r.Out.Respond(c.reply, c.Method, c.id, data)
	} else {
		r.Out.Release()
	}
	if f := r.Hooks.DownlinkDone; f != nil {
		f(events.DownlinkResult{
			Method: c.Method, ID: c.id, Code: int(code),
			Executed: executed, Replied: replied, Duration: time.Since(c.start),
		})
	}
}

func (r *Router) storageError(c *request, err error) {
	if f := r.Hooks.DedupFailed; f != nil {
		f(c.Method, c.id, err)
	}
}

func (r *Router) rawReply(c *request, res result) ([]byte, alink.Code) {
	if res.code == alink.CodeOK {
		payload, ok := res.data.([]byte)
		if !ok || len(payload) == 0 {
			return nil, res.code
		}
		if r.Out.Fits(c.reply, payload) {
			return bytes.Clone(payload), res.code
		}
		res.code = oversized
	}
	if f := r.Handlers.Raw.Error; f != nil {
		if b, ok := f(c.data, int(res.code)); ok && len(b) > 0 && r.Out.Fits(c.reply, b) {
			return bytes.Clone(b), res.code
		}
	}
	return nil, res.code
}

func (r *Router) jsonReply(c *request, res result) ([]byte, alink.Code) {
	reply := alink.Reply{ID: c.id, Code: res.code, Msg: res.msg}
	if res.data != nil {
		b, err := json.Marshal(res.data)
		if err != nil {
			reply.Code = failed
		} else {
			reply.Data = b
		}
	}
	b, err := alink.EncodeReply(reply)
	switch {
	case err != nil:
		reply.Code = failed
	case !r.Out.Fits(c.reply, b):
		reply.Code = oversized
	default:
		return b, reply.Code
	}
	b, err = alink.EncodeReply(alink.Reply{ID: c.id, Code: reply.Code})
	if err != nil || !r.Out.Fits(c.reply, b) {
		return nil, reply.Code
	}
	return b, reply.Code
}
