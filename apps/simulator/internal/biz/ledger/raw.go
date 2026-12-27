package ledger

import (
	"slices"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
)

// Flight 从调度持续到原始报文的最终结果，保存生成时的阶段。
type Flight struct {
	Message load.Message
	Phase   int
	Sampled bool
	Outcome Outcome
}

// RawBook 是单台透传设备每条未配对上行的状态。调用者串行使用。
type RawBook struct {
	waiting map[string]*Flight
	replies []int64
}

// Add 仅登记要求应答的报文，0x05 报文在实际写出后由 Sent 另行登记。
func (r *RawBook) Add(p *Flight) {
	if r.waiting == nil {
		r.waiting = map[string]*Flight{}
	}
	r.waiting[p.Outcome.ID] = p
}

// Sent 由 SDK 的写出观察回调提供时间。
func (r *RawBook) Sent(id string, ms int64) {
	if p := r.waiting[id]; p != nil {
		if p.Outcome.SentMS == 0 {
			p.Outcome.SentMS = ms
		}
		return
	}
	r.expire(ms)
	r.replies = append(r.replies, ms)
}

func (r *RawBook) expire(nowMS int64) {
	r.replies = slices.DeleteFunc(r.replies, func(t int64) bool { return t < nowMS-60000 })
}

// Commit 合并 MQTT 层结果和已经先到达的应用应答。未匹配时继续保留候选。
func (r *RawBook) Commit(o Outcome) *Flight {
	p := r.waiting[o.ID]
	if p == nil {
		return nil
	}
	was := p.Outcome
	if was.SentMS != 0 {
		o.SentMS = was.SentMS
	}
	if was.RepliedMS != 0 {
		o.Code = was.Code
		o.RepliedMS = was.RepliedMS
	}
	p.Outcome = o
	if o.Committed && o.RepliedMS == 0 {
		return nil
	}
	return r.finish(p)
}

func (r *RawBook) finish(p *Flight) *Flight {
	delete(r.waiting, p.Outcome.ID)
	if p.Outcome.RepliedMS != 0 {
		if p.Outcome.Code == 200 {
			p.Outcome.Result = "ok"
		} else {
			p.Outcome.Result = "reply_error"
		}
	}
	return p
}

// RawMatch 区分需要等 MQTT 确认的应答和只需单独计数的解码故障。
type RawMatch uint8

const (
	// RawMatched 表示可按原消息处理。重复应答或 MQTT 尚未确认时返回空记录。
	RawMatched RawMatch = iota
	// RawSupplement 表示唯一候选是无需平台应答的 0x05 帧。
	RawSupplement
	// RawAmbiguous 表示空 ID 应答无法归属。
	RawAmbiguous
)

// Reply 无论 MQTT 确认与应答的先后顺序如何，每条消息都只交付一次。
func (r *RawBook) Reply(id string, code int, ms int64, d *Device) (*Flight, RawMatch) {
	p := r.waiting[id]
	if id == "" {
		var ambiguous bool
		p, ambiguous = r.choose(ms, d)
		if ambiguous {
			return nil, RawAmbiguous
		}
		if p == nil {
			return nil, RawSupplement
		}
	}
	if p == nil || p.Outcome.RepliedMS != 0 {
		return nil, RawMatched
	}
	p.Outcome.Code, p.Outcome.RepliedMS = code, ms
	if !p.Outcome.Committed {
		return nil, RawMatched
	}
	return r.finish(p), RawMatched
}

// Disconnect 清除断开连接上的所有候选，未确认的消息可由 SDK 下次重连后重发。
func (r *RawBook) Disconnect() []*Flight {
	r.replies = nil
	var completed []*Flight
	for _, p := range r.waiting {
		if p.Outcome.Committed {
			p.Outcome.Result = "reply_timeout"
			completed = append(completed, r.finish(p))
		} else {
			p.Outcome.SentMS = 0
		}
	}
	return completed
}

// Pending 返回仍需等待的消息数，含尚未完成的 MQTT 确认。
func (r *RawBook) Pending() int { return len(r.waiting) }

func (r *RawBook) choose(ms int64, d *Device) (*Flight, bool) {
	var p *Flight
	r.expire(ms)
	candidates := len(r.replies)
	for _, q := range r.waiting {
		if q.Outcome.SentMS != 0 && q.Outcome.RepliedMS == 0 {
			p = q
			candidates++
		}
	}
	if candidates != 1 {
		for _, q := range r.waiting {
			if q.Outcome.SentMS != 0 && q.Outcome.RepliedMS == 0 {
				d.Exclude(q.Message)
			}
		}
		return nil, true
	}
	if p == nil {
		r.replies = nil
		return nil, false
	}

	return p, false
}
