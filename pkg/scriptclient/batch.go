package scriptclient

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// batch 发出一次请求，返回已处理的输入条数。租户名额占满时，等待中的同类调用会并入同一次请求。
func (c *Client) batch(ctx context.Context, p *pool, ref ScriptRef, method method,
	in []Input, out []Output, requestID uuid.UUID,
) (int, result) {
	if err := ctx.Err(); err != nil {
		return 0, rejection(p.name, unsent(err))
	}
	n := batchSize(in)
	if !ref.validFor(method) || !valid(in[:n], method) {
		return 0, rejection(p.name, ErrInvalidArgument)
	}
	until := c.quota.clock.Now().Add(c.quota.wait)
	t := newTicket(ref, method, in[:n])
	t.requestID = requestID
	for {
		if c.scripts.blocked(ref) {
			return 0, result{code: 6801, reason: clientOpen}
		}
		if !c.PoolAvailable(p.name) {
			return 0, rejection(p.name, ErrPoolUnavailable)
		}
		group, a, err := c.quota.enter(ctx, t, until)
		switch {
		case err != nil:
			return 0, rejection(p.name, err)
		case a == nil:
			return c.execute(ctx, p, t, group, until, out)
		case !a.requeue:
			return copy(out, a.out), a.result
		}
	}
}

// execute 持有租户名额并发出请求。group 是并入本次的其他调用，返回前都会得到各自的结果或重新排队。
func (c *Client) execute(ctx context.Context, p *pool, t *ticket, group []*ticket, until time.Time,
	out []Output,
) (int, result) {
	defer c.quota.leave(t.ref.TenantID)
	if p.slots != nil {
		if err := c.quota.take(ctx, p.slots, until); err != nil {
			requeue(group)
			return 0, rejection(p.name, err)
		}
		defer func() { <-p.slots }()
	}
	a := c.scripts.begin(t.ref, false)
	if a.isolated {
		// 疑似版本逐条串行发出，不与其他调用合并。
		requeue(group)
		group = nil
		if err := c.quota.take(ctx, c.scripts.serial, until); err != nil {
			return 0, rejection(p.name, err)
		}
		defer func() { <-c.scripts.serial }()
		a = c.scripts.begin(t.ref, true)
	}
	if a.state == nil {
		requeue(group)
		return 0, result{code: 6801, reason: clientOpen}
	}
	in := t.in
	if a.isolated {
		in = in[:1]
	}
	group = c.affordable(ctx, len(in), group)
	if len(group) == 0 {
		r := c.invoke(ctx, p, t.ref, t.method, in, out[:len(in)], t.requestID)
		c.scripts.finish(ctx, p.name, t.ref, a, r.outcome)
		return len(in), r
	}
	ctx, cancel := detach(ctx)
	defer cancel()
	all := combine(t, group)
	results := make([]Output, len(all))
	r := c.invoke(ctx, p, t.ref, t.method, all, results, t.requestID)
	c.scripts.finish(ctx, p.name, t.ref, a, r.outcome)
	distribute(results[len(in):], r, group)
	restore(results, in)
	return copy(out, results[:len(in)]), r
}

// affordable 在剩余时间容不下合并后的执行预算时只保留自己的输入，其余重新排队。
func (c *Client) affordable(ctx context.Context, own int, group []*ticket) []*ticket {
	deadline, ok := ctx.Deadline()
	if len(group) == 0 || !ok {
		return group
	}
	size := own
	for _, t := range group {
		size += len(t.in)
	}
	if fits(time.Until(deadline), size) {
		return group
	}
	requeue(group)
	return nil
}

// detach 保留截止时间，不随发起者取消：请求里还有其他调用方的输入。
func detach(ctx context.Context) (context.Context, context.CancelFunc) {
	shared := context.WithoutCancel(ctx)
	if deadline, ok := ctx.Deadline(); ok {
		return context.WithDeadline(shared, deadline)
	}
	return context.WithCancel(shared)
}

// combine 拼接输入并重新编号，不同调用方的关联标识可能相同。
func combine(head *ticket, group []*ticket) []Input {
	all := slices.Clone(head.in)
	for _, t := range group {
		all = append(all, t.in...)
	}
	for i := range all {
		all[i].ID = strconv.Itoa(i)
	}
	return all
}

func distribute(results []Output, r result, group []*ticket) {
	for _, t := range group {
		own := results[:len(t.in):len(t.in)]
		results = results[len(t.in):]
		restore(own, t.in)
		t.done <- answer{out: own, result: r}
	}
}

func restore(results []Output, in []Input) {
	for i := range in {
		results[i].ID = in[i].ID
	}
}
