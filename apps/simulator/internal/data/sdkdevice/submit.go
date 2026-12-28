package sdkdevice

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/pkg/idgen"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

type attempt struct {
	id          string
	sent, acked int64
}

// 从首次写出计算应答时延。平台应答可能先于确认观察回调到达，必须在写出前
// 登记透传候选。补足的指令应答也经本回调登记，SDK 自行发出的真实下行应答不登记。
func (d *driver) sending(id string, at time.Time) {
	if id == "" {
		return
	}
	ms := at.UnixMilli()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.raw != nil {
		d.raw.Sent(id, ms)
	}
	if !slices.ContainsFunc(d.attempts, func(x attempt) bool { return x.id == id }) {
		d.attempts = append(d.attempts, attempt{id: id, sent: ms})
	}
}

// 已完成或不属于模拟器主动上报的消息都不再建立记录。
func (d *driver) attempt(a device.UplinkAttempt) {
	if a.Err == nil && a.Code < 128 {
		d.slot.Metrics().Commit(d.slot.Group.Name, a.Duration)
	}
	if a.RetryCause != "" {
		d.slot.Metrics().Resend(a.RetryCause, 1)
	}
	if a.ID == "" || a.Err != nil || a.Code >= 128 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	i := slices.IndexFunc(d.attempts, func(x attempt) bool { return x.id == a.ID })
	if i >= 0 && d.attempts[i].acked == 0 {
		d.attempts[i].acked = a.SentAt.Add(a.Duration).UnixMilli()
	}
}

func (d *driver) Submit(ctx context.Context, phase int, m load.Message, sample bool) error {
	f := &ledger.Flight{Message: m, Phase: phase, Sampled: sample}
	if m.Kind == load.Reply {
		f.Outcome.ID = idgen.NewString()
	} else if d.raw != nil {
		d.serial++
		f.Outcome.ID = m.RawID(d.prefix+strconv.FormatUint(d.serial, 36), d.factory.loops)
		d.mu.Lock()
		d.raw.Add(f)
		d.mu.Unlock()
	}
	d.wg.Add(1)
	d.slot.Metrics().Queue(d.slot.Group.Name, 1)
	done := func(r *device.Receipt, err error) {
		defer d.wg.Done()
		d.complete(ctx, f, r, err)
	}
	receipt, err := d.publish(ctx, m, f.Outcome.ID, device.WithCompletion(done))
	if err != nil {
		done(nil, err)
		return err
	}
	d.slot.Book.Enqueued(m, receipt.ID)
	return nil
}

func (d *driver) publish(ctx context.Context, m load.Message, id string, done device.ReportOption,
) (*device.Receipt, error) {
	if d.raw != nil {
		b, err := encodeRaw(m, id, d.factory.loops)
		if err != nil {
			return nil, err
		}
		return d.client.PublishRaw(ctx, b, device.WithPublicationID(id), done)
	}
	if m.Kind == load.Reply {
		name, b, err := d.supplement(id)
		if err != nil {
			return nil, err
		}
		return d.client.Publish(ctx, name, b, device.WithPublicationID(id), done)
	}
	stamp := device.WithTimestamp(time.UnixMilli(m.Timestamp))
	switch m.Kind {
	case load.Property:
		return d.reportProperties(ctx, m, stamp, done)
	case load.Event:
		return d.client.ReportEvent(ctx, "sample", event{m.EventNo}, stamp, done)
	default:
		return d.client.ReportBatch(ctx, batch(m), stamp, done)
	}
}

func (d *driver) complete(ctx context.Context, p *ledger.Flight, r *device.Receipt, err error) {
	d.slot.Metrics().Queue(d.slot.Group.Name, -1)
	d.mu.Lock()
	o := outcome(p.Outcome.ID, r, err, d.slot.ClockMS())
	ix := slices.IndexFunc(d.attempts, func(x attempt) bool { return x.id == o.ID })
	if ix >= 0 {
		o.SentMS, o.AckedMS = d.attempts[ix].sent, d.attempts[ix].acked
		d.attempts = slices.Delete(d.attempts, ix, ix+1)
	}
	if d.raw != nil && p.Message.Kind != load.Reply {
		p = d.raw.Commit(o)
	} else {
		p.Outcome = o
	}
	d.mu.Unlock()
	if p == nil {
		return
	}
	d.slot.Complete(p)
	if p.Message.Replay && o.Code == 200 && o.Result == "ok" {
		d.replay(ctx, p.Message, o.ID)
	}
}

func outcome(id string, r *device.Receipt, err error, ms int64) ledger.Outcome {
	o := ledger.Outcome{ID: id, Result: "ok"}
	if r != nil {
		o.ID, o.Committed, o.Attempts = r.ID, r.Committed, r.Attempts
		if r.Reply != nil {
			o.Code = int(r.Reply.Code)
			o.RepliedMS = ms
		}
	}
	if err == nil {
		return o
	}
	if nack, ok := errors.AsType[*device.RejectedError](err); ok {
		o.Code = int(nack.Code)
		o.Result = "rejected"
	} else if reply, ok := errors.AsType[*device.ReplyError](err); ok {
		o.Code = reply.Code
		o.Result = "reply_error"
	} else if errors.Is(err, device.ErrReplyTimeout) {
		o.Result = "reply_timeout"
	} else {
		o.Result = "abandoned"
	}
	return o
}

func (d *driver) rawReply(_ context.Context, b []byte) {
	id, code, err := decodeAck(b)
	if err != nil {
		return
	}
	d.mu.Lock()
	p, match := d.raw.Reply(id, code, d.slot.ClockMS(), d.slot.Book)
	d.mu.Unlock()
	if p != nil {
		d.slot.Complete(p)
	} else if match != ledger.RawMatched {
		d.slot.Unassigned(code, match == ledger.RawAmbiguous)
	}
}

// SDK 在入队前已完成编码。字典按列数复用，序号与所有列的值每次都重写。
func (d *driver) reportProperties(ctx context.Context, m load.Message, stamp, done device.ReportOption,
) (*device.Receipt, error) {
	if m.PlannedMS != 0 {
		return d.client.ReportProperties(ctx, properties(m, 0), stamp, done)
	}
	pool := &d.factory.properties[m.Width]
	cached, _ := pool.Get().(*device.Properties)
	if cached == nil {
		cached = new(make(device.Properties, m.Width))
	}
	p := *cached
	p["seq"] = m.Seq
	for i := 1; i < m.Width; i++ {
		p[d.factory.keys[i]] = value(m.Seq, i)
	}
	if m.Extra {
		p["extra"] = strings.Repeat("s", 8192)
	}
	receipt, err := d.client.ReportProperties(ctx, p, stamp, done)
	if m.Extra {
		delete(p, "extra")
	}
	pool.Put(cached)
	return receipt, err
}
