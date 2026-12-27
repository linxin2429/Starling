package inbound

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"strings"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/sdk/device-go/dedup"
	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
)

type request struct {
	message
	id              string
	durable, record bool
	timeout         time.Duration
	invoke          func(context.Context) (any, error)
}

func (c *request) key() dedup.Key { return dedup.Key{Method: c.Method, ID: c.id} }

func (r *Router) accept(ctx context.Context, m message) {
	c := &request{message: m, timeout: r.Timeout}
	if code := r.prepare(c); code != 0 {
		if c.id == "" {
			r.Out.Release()
			r.ignored(m, "malformed", "", 0)
		} else {
			r.received(c, false)
			r.answer(ctx, c, result{code: code}, false)
		}
		return
	}
	if c.id != "" {
		if !r.begin(ctx, c) {
			return
		}
	} else {
		r.received(c, false)
	}
	r.schedule(ctx, c)
}

func (r *Router) received(c *request, duplicate bool) {
	if f := r.Hooks.DownlinkReceived; f != nil {
		f(events.Downlink{ID: c.id, Method: c.Method, Topic: c.name, Bytes: len(c.data), Duplicate: duplicate})
	}
}

func (r *Router) begin(ctx context.Context, c *request) bool {
	entry, err := r.Store.Begin(context.WithoutCancel(ctx), c.key(), c.durable)
	c.record = err != nil || entry.Status == dedup.New
	r.received(c, !c.record)
	if err != nil {
		r.storageError(c, err)
		r.answer(ctx, c, result{code: failed}, false)
		return false
	}
	switch entry.Status {
	case dedup.New:
		return true
	case dedup.Executing:
		r.Out.Release()
	case dedup.Completed:
		code := alink.CodeOK
		if c.Kind != topic.KindDownRaw {
			if rep, err := alink.ParseReply(entry.Reply); err == nil {
				code = rep.Code
			}
		}
		r.emit(c, entry.Reply, code, false)
	case dedup.Interrupted:
		r.answer(ctx, c, result{code: interrupted}, false)
	}
	return false
}

func (r *Router) schedule(ctx context.Context, c *request) {
	l, n := &r.serial, 1
	if c.Kind == topic.KindService {
		l, n = &r.parallel, r.Concurrency
	}
	r.mu.Lock()
	if r.stopped.Load() || (l.active >= n && len(r.serial.queue)+len(r.parallel.queue) >= r.Queue) {
		r.mu.Unlock()
		r.answer(ctx, c, result{code: alink.CodeTooManyRequests}, false)
		return
	}
	r.launch(l, n, func() { r.execute(ctx, c) })
	r.mu.Unlock()
}

func (r *Router) prepare(c *request) alink.Code {
	if c.Kind == topic.KindDownRaw {
		return r.prepareRaw(c)
	}
	req, err := alink.ParseRequest(c.data)
	c.id = req.ID
	if err != nil {
		return alink.CodeBadRequest
	}
	if req.Method != "" && req.Method != c.Method {
		return alink.CodeUnsupported
	}
	var ts time.Time
	if !req.Timestamp.IsZero() {
		ms, err := req.Timestamp.Millis()
		if err != nil {
			return alink.CodeBadRequest
		}
		ts = time.UnixMilli(ms)
	}
	switch c.Kind {
	case topic.KindPropertySet:
		return r.propertySet(c, req, ts)
	case topic.KindPropertyGet:
		return r.propertyGet(c, req)
	case topic.KindService:
		return r.service(c, req, ts)
	default:
		return alink.CodeUnsupported
	}
}

func (r *Router) prepareRaw(c *request) alink.Code {
	c.durable = true
	c.Method = "thing.model.down_raw"
	raw := r.Handlers.Raw
	if raw.ID != nil {
		if id, ok := raw.ID(c.data); ok {
			if id == "" || len(id) > alink.MaxIDBytes || strings.Contains(id, "\n") {
				return alink.CodeBadRequest
			}
			c.id = id
		}
	}
	c.invoke = func(ctx context.Context) (any, error) { return raw.Handle(ctx, c.data) }
	return 0
}

func (r *Router) propertySet(c *request, req alink.Request, ts time.Time) alink.Code {
	h := r.Handlers.Set
	if h == nil {
		return alink.CodeUnsupported
	}
	var props map[string]json.RawMessage
	if req.Params.Kind() != '{' || jsonv2.Unmarshal(req.Params, &props) != nil {
		return alink.CodeInvalidParams
	}
	if r.Model != nil {
		for id, raw := range props {
			if _, err := r.Model.WritableProperty(id, []byte(raw)); err != nil {
				return alink.CodeInvalidParams
			}
		}
	}
	c.invoke = func(ctx context.Context) (any, error) {
		return nil, h(ctx, PropertySet{ID: c.id, Time: ts, Params: props})
	}
	return 0
}

func (r *Router) propertyGet(c *request, req alink.Request) alink.Code {
	h := r.Handlers.Get
	if h == nil {
		return alink.CodeUnsupported
	}
	var ids []string
	if req.Params.Kind() != '[' || jsonv2.Unmarshal(req.Params, &ids) != nil {
		return alink.CodeInvalidParams
	}
	for _, id := range ids {
		if id == "" || (r.Model != nil && !r.Model.HasProperty(id)) {
			return alink.CodeInvalidParams
		}
	}
	c.invoke = func(ctx context.Context) (any, error) { return h(ctx, ids) }
	return 0
}

func (r *Router) service(c *request, req alink.Request, ts time.Time) alink.Code {
	s, found := r.Handlers.Services[c.Identifier]
	if !found {
		return alink.CodeUnsupported
	}
	if req.Params.Kind() != '{' {
		return alink.CodeInvalidParams
	}
	if r.Model != nil {
		if _, _, err := r.Model.ServiceInputs(c.Identifier, req.Params); err != nil {
			return alink.CodeInvalidParams
		}
	}
	c.durable = true
	c.timeout = s.Timeout
	call := ServiceCall{ID: c.id, Service: c.Identifier, Time: ts, Params: json.RawMessage(req.Params)}
	c.invoke = func(ctx context.Context) (any, error) { return s.Handle(ctx, call) }
	return 0
}
