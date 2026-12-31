package workflow

import (
	"cmp"
	"encoding/json/v2"
	"math"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

const (
	deviceSource   = "rule-eval"
	sourceReplaced = "STREAM_REPLACED"
	lossUnknown    = "UNLOCATED_LOSS"
	// sourceRetired 表示旧来源代的进度已归档，不再读取，只有它的缺口仍然影响窗口。
	sourceRetired = "SOURCE_RETIRED"
	// sourceRenewed 表示进度已换成新来源代的流，缺口的时段沿用归档时的登记。
	sourceRenewed = "SOURCE_RENEWED"
)

// sourceRow 在平台保留租户下只存物理位置和时间。Completed 包含已隔离的缺口，不能单独证明窗口完整。
type sourceRow struct {
	StreamSince, ConsumerSince, CheckedAt time.Time
	FirstSeq, TailSeq, AckFloor, Pending  uint64
	Unacked, Redelivered                  int
	StalledSince                          time.Time
	Completed                             uint64
	Sparse                                []byte
	GapFirst, GapLast                     uint64
	GapStart, GapEnd                      time.Time
	GapReason                             string
	lost                                  []uint64
	unlocated                             bool
}

type serialRange struct{ First, Last uint64 }

func (p *sourceRow) lose(first, last uint64, at time.Time, reason string) {
	if first == 0 || first > last {
		return
	}
	if p.GapFirst == 0 {
		p.GapFirst = first
	}
	// 换流后仍保留归档缺口的起点。
	if p.GapStart.IsZero() {
		p.GapStart = p.StreamSince
	}
	p.GapFirst = min(p.GapFirst, first)
	p.GapLast = max(p.GapLast, last)
	if p.GapEnd.Before(at) {
		p.GapEnd, p.GapReason = at, reason
	}
}

// advance 只合并本批有最终处置的序号。保留前序缺位，不能用并发批次的最大位置跨过待处理消息。
func (p *sourceRow) advance(in []wf.SourceReceipt, at time.Time) error {
	return p.receipts(in, at, "DEAD_LETTER")
}

func (p *sourceRow) receipts(in []wf.SourceReceipt, at time.Time, reason string) error {
	var spans []serialRange
	if err := json.Unmarshal(p.Sparse, &spans); err != nil {
		return corrupt()
	}
	known := spans
	for _, v := range in {
		if v.Sequence == 0 || v.Sequence > math.MaxInt64 {
			return corrupt()
		}
		if v.Sequence <= p.Completed {
			continue
		}
		if v.Lost {
			if _, covered := slices.BinarySearchFunc(known, v.Sequence, containsSerial); covered {
				continue
			}
			p.lose(v.Sequence, v.Sequence, at, reason)
		}
		spans = append(spans, serialRange{v.Sequence, v.Sequence})
	}
	return p.merge(spans)
}

func containsSerial(s serialRange, seq uint64) int {
	switch {
	case s.Last < seq:
		return -1
	case s.First > seq:
		return 1
	default:
		return 0
	}
}

func (p *sourceRow) merge(spans []serialRange) error {
	slices.SortFunc(spans, func(a, b serialRange) int { return cmp.Compare(a.First, b.First) })
	merged := spans[:0]
	for _, s := range spans {
		if s.First == 0 || s.Last < s.First || s.Last > math.MaxInt64 {
			return corrupt()
		}
		switch {
		case s.First <= p.Completed+1:
			p.Completed = max(p.Completed, s.Last)
		case len(merged) > 0 && s.First <= merged[len(merged)-1].Last+1:
			tail := &merged[len(merged)-1]
			tail.Last = max(tail.Last, s.Last)
		default:
			merged = append(merged, s)
		}
	}
	// 代理每个分区的未决数上限为 4096。额外预留一倍，拒绝无界历史或损坏的证明。
	if len(merged) > 8192 {
		return unavailable("来源缺口超过待核对预算")
	}
	raw, err := encode(merged)
	if err == nil {
		p.Sparse = raw
	}
	return err
}

func (p *sourceRow) sealed() bool {
	return p.GapReason == sourceReplaced || p.GapReason == lossUnknown
}

func (p *sourceRow) inspectEvents(now sourceRow) error {
	if now.FirstSeq > p.Completed+1 {
		p.lose(p.Completed+1, now.FirstSeq-1, now.CheckedAt, "RETENTION")
		p.Completed = now.FirstSeq - 1
	}
	if now.AckFloor > p.Completed {
		p.lose(p.Completed+1, now.AckFloor, now.CheckedAt, "MISSING_PROOF")
		p.Completed = now.AckFloor
	}
	positions := make([]wf.SourceReceipt, 0, len(now.lost))
	for _, seq := range now.lost {
		positions = append(positions, wf.SourceReceipt{Sequence: seq, Lost: true})
	}
	return p.receipts(positions, now.CheckedAt, "BROKER_LOSS")
}

// 共用流只在上次明确有未决投递、这段记录已全部过期且无确认进展时记录疑似缺口。
func (p *sourceRow) inspectFiltered(now sourceRow) {
	if (p.Pending > 0 || p.Unacked > 0) && now.FirstSeq > p.TailSeq && now.AckFloor <= p.AckFloor {
		p.lose(p.AckFloor+1, p.TailSeq, now.CheckedAt, "FILTERED_RETENTION")
	}
	for _, seq := range now.lost {
		if seq > p.GapLast || seq < p.GapFirst {
			p.lose(seq, seq, now.CheckedAt, "BROKER_LOSS")
		}
	}
}

// replace 封存整个来源的进度。
func (p *sourceRow) replace(at time.Time, reason string) {
	p.lose(1, max(1, p.Completed, p.TailSeq), at, reason)
	p.GapReason, p.CheckedAt = reason, at
}

func (p *sourceRow) retired() bool { return p.GapReason == sourceRetired }

// retire 归档旧来源代的进度。最近一次核对之后的上报不能证明已经处理，到此刻为止全部记为缺口。
func (p *sourceRow) retire(at time.Time) {
	if p.GapStart.IsZero() {
		p.GapStart = p.CheckedAt
	}
	next := p.Completed + 1
	if p.GapFirst == 0 {
		p.GapFirst = next
	}
	p.GapLast = max(p.GapLast, p.TailSeq, next)
	if p.GapEnd.Before(at) {
		p.GapEnd = at
	}
	p.GapReason = sourceRetired
}

// renew 把归档的进度换成新来源代的流。序号重新开始，只保留缺口的时段。
func (p *sourceRow) renew(since, at time.Time) {
	*p = sourceRow{
		StreamSince: since, CheckedAt: at, Sparse: []byte("[]"),
		GapStart: p.GapStart, GapEnd: p.GapEnd, GapReason: sourceRenewed,
	}
}

// follow 更新遥测日志的巡检结果。日志按位置裁剪，首序号前移不代表丢失，丢失由读者按序号发现。
func (p *sourceRow) follow(b telemetry.Bounds, settled uint64, at time.Time) {
	pending := b.Last - settled
	if pending == 0 {
		p.StalledSince = time.Time{}
	} else if p.StalledSince.IsZero() || settled > p.Completed {
		p.StalledSince = at
	}
	p.CheckedAt, p.FirstSeq, p.TailSeq = at, b.First, b.Last
	p.AckFloor, p.Completed, p.Pending = settled, settled, pending
}

// inspect 先读取消费者再读取流。代理确认位置超过已持久化的处置证明只用于发现丢失，绝不补签成功。
func (p *sourceRow) inspect(now sourceRow, durable string) error {
	if !p.StreamSince.Equal(now.StreamSince) || now.unlocated {
		// 同名流可能从 1 重新编号。保留旧进度和旧创建时间供查证，封存后不能用新流重投自动解除。
		reason := sourceReplaced
		if now.unlocated {
			reason = lossUnknown
		}
		p.replace(now.CheckedAt, reason)
		return nil
	}
	if now.CheckedAt.Before(p.CheckedAt) {
		return nil
	}
	if now.Pending > 0 || now.Unacked > 0 {
		if p.StalledSince.IsZero() || now.AckFloor > p.AckFloor || now.Pending < p.Pending || now.Unacked < p.Unacked {
			p.StalledSince = now.CheckedAt
		}
	} else {
		p.StalledSince = time.Time{}
	}
	// 只有 rule-eval 消费 EVENTS 全部物理位置。共用 DOMAIN 与 TIMERS 的过滤消费者不能推断序号连续性。
	if durable == deviceSource {
		if err := p.inspectEvents(now); err != nil {
			return err
		}
	} else {
		p.inspectFiltered(now)
	}
	p.ConsumerSince, p.CheckedAt = now.ConsumerSince, now.CheckedAt
	p.FirstSeq, p.TailSeq, p.AckFloor = now.FirstSeq, now.TailSeq, now.AckFloor
	p.Pending, p.Unacked, p.Redelivered = now.Pending, now.Unacked, now.Redelivered
	return nil
}

func (p sourceRow) check(validFrom time.Time, target uint64) wf.SourceCheck {
	return wf.SourceCheck{Target: target, Pending: p.Completed < target, Lost: p.lostSince(validFrom)}
}

// lostSince 判断从 validFrom 开始的状态段是否跨越缺口。
func (p *sourceRow) lostSince(validFrom time.Time) bool {
	return !p.GapEnd.IsZero() && !validFrom.After(p.GapEnd)
}
