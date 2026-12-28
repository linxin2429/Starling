package biz

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
)

const (
	maxScriptInputs = 16
	maxScriptBytes  = 7 << 19
	retryDeliveries = 20
)

type scriptKey struct {
	ScriptRef
	transform bool
}

type invocation struct {
	key    scriptKey
	jobs   []*work
	inputs []ScriptInput
	bytes  int
}

// batchScripts 保证每次调用属于同一租户、产品、版本和函数。ID 的序号还区分同一个 mid 的重复投递。
func batchScripts(jobs []*work, encode bool) []*invocation {
	current := make(map[scriptKey]*invocation)
	var calls []*invocation
	for i, w := range jobs {
		if encode && (!w.ms.encode || w.reply.Payload == nil) {
			continue
		}
		if w.p.Config.ScriptVersion == 0 {
			w.output = ScriptOutput{Code: alink.CodeScriptNotFound, Reason: "script_missing"}
			continue
		}
		key := scriptKey{
			ScriptRef: ScriptRef{TenantID: w.e.TenantID, ProductID: w.e.ProductID, Version: w.p.Config.ScriptVersion},
			transform: w.r.op == custom,
		}
		in := ScriptInput{ID: w.e.MID.String() + "-" + strconv.Itoa(i), Topic: w.e.Topic, Data: w.e.Payload}
		if encode {
			in.Topic, in.Data = w.reply.Topic, w.reply.Payload
		}
		c := current[key]
		if c == nil || len(c.jobs) >= maxScriptInputs || c.bytes+len(in.Data) > maxScriptBytes {
			c = &invocation{key: key}
			calls = append(calls, c)
			current[key] = c
		}
		c.jobs = append(c.jobs, w)
		c.inputs = append(c.inputs, in)
		c.bytes += len(in.Data)
	}
	return calls
}

func (p *Pipeline) runScripts(ctx context.Context, jobs []*work, encode, lagging bool) {
	calls := batchScripts(jobs, encode)
	if len(calls) == 0 {
		return
	}
	name := "script"
	if encode {
		name = "encode"
	}
	stage, done := p.stage(ctx, name, scriptBudget)
	if deadline, ok := ctx.Deadline(); ok && (ctx.Err() != nil || (encode && p.Clock.Until(deadline) < scriptBudget)) {
		for _, c := range calls {
			for _, w := range c.jobs {
				w.err = ErrProcessing
			}
		}
		done()
		return
	}
	tenant := calls[0].key.TenantID
	pool := p.Scripts.Pool(tenant)
	err := ErrPoolUnavailable
	if p.Scripts.PoolAvailable(pool) {
		err = p.load.admit(tenant, pool, len(calls), p.Clock.Now(), lagging, jobs[0].e.Retry)
	}
	if err == nil {
		p.invokeAll(stage, calls, pool, encode)
	} else {
		for _, c := range calls {
			p.scriptFailure(c, pool, encode, err)
		}
	}
	done()
	// P3 必须先使转存成为唯一的持久决定，再由选中阶段派发。
	if p.Ingest == nil {
		p.transfer(ctx, jobs, pool)
	}
}

func (p *Pipeline) invokeAll(ctx context.Context, calls []*invocation, pool string, encode bool) {
	if len(calls) == 1 {
		p.invoke(ctx, calls[0], pool, encode)
		return
	}
	var group sync.WaitGroup
	for _, c := range calls {
		group.Go(func() { p.invoke(ctx, c, pool, encode) })
	}
	group.Wait()
}

func (p *Pipeline) invoke(ctx context.Context, c *invocation, pool string, encode bool) {
	defer recoverJobs(c.jobs)
	start := p.Clock.Now()
	fn := p.Scripts.Decode
	if encode {
		fn = p.Scripts.Encode
	} else if c.key.transform {
		fn = p.Scripts.Transform
	}
	var cost time.Duration
	var busy bool
	defer func() { p.load.finish(c.key.TenantID, pool, p.Clock.Now(), c.jobs[0].e.Retry, busy, cost) }()
	out, err := fn(ctx, c.key.ScriptRef, c.inputs)
	if len(out) != len(c.inputs) && err == nil {
		err = ErrPoolUnavailable
	}
	if err == nil {
		cost = p.Clock.Since(start) / time.Duration(len(c.inputs))
	}
	busy = errors.Is(err, ErrTenantOverloaded)
	if err != nil {
		p.scriptFailure(c, pool, encode, err)
		return
	}
	for i, w := range c.jobs {
		switch {
		case !encode:
			w.output = out[i]
		case out[i].Code != alink.CodeOK:
			w.out.reason = "reply_encode_failed"
		default:
			w.reply.Payload = out[i].Data
		}
	}
}

func (p *Pipeline) scriptFailure(c *invocation, pool string, encode bool, err error) {
	overload := errors.Is(err, ErrTenantOverloaded)
	corrupted := errors.Is(err, ErrScriptCorrupted)
	for _, w := range c.jobs {
		e := w.e
		w.pool = pool
		if overload {
			w.warning = "tenant_overload"
		}
		switch {
		case encode && (overload || corrupted):
			w.out.reason = "reply_encode_failed"
		case corrupted:
			w.err = err
		case e.Retry && overload && e.NumDelivered >= retryDeliveries:
			w.overloaded()
		case e.Retry:
			w.err = err
		case !p.load.reserve(e.TenantID, int64(len(e.Bytes)), p.Clock.Now(), overload):
			w.overloaded()
			p.Metrics.OverloadRejected(pool)
		default:
			w.pool, w.deferReason = pool, "platform"
			if overload {
				w.deferReason = "tenant_overload"
			}
		}
	}
}

func (w *work) overloaded() {
	w.output = ScriptOutput{Code: alink.CodeScriptFailed, Reason: "script_tenant_busy"}
}

func (p *Pipeline) transfer(ctx context.Context, jobs []*work, pool string) {
	var pending []*work
	var envs []Envelope
	for _, w := range jobs {
		if w.deferReason != "" && w.active() {
			pending = append(pending, w)
			envs = append(envs, w.e)
		}
	}
	if len(pending) == 0 {
		return
	}
	ctx, done := p.stage(ctx, "defer", publishBudget)
	defer done()
	errs := p.Publisher.Defer(ctx, envs, pool)
	for i, w := range pending {
		switch {
		case i >= len(errs):
			w.err = ErrProcessing
		case errs[i] != nil:
			w.err = errs[i]
		default:
			w.deferred = true
			p.Metrics.ScriptRetry(pool, w.deferReason)
		}
	}
}
