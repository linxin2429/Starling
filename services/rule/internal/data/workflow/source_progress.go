package workflow

import (
	"cmp"
	"encoding/json/v2"
	"math"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

const (
	deviceSource = "rule-eval"
	// sourceRenewed 表示进度已换成新来源代的流，缺口的时段沿用归档时的登记。
	sourceRenewed = "SOURCE_RENEWED"
	// sourceRecovered 表示封存已由恢复命令解除，此前的时段记为缺口。
	sourceRecovered = "STREAM_RECOVERED"

	// clockMargin 是界限比登记时刻多出的余量。上报由接入节点盖接收时刻，登记由规则副本盖时刻，两者至多相差这么多。
	clockMargin = 2 * time.Second
	// legacyWindow 是上一版本最近一次写入之后仍视为缺口的时长。每个副本每分钟巡检全部分区，这里取两个周期。
	legacyWindow = 2 * time.Minute
)

var (
	sourceReplaced = observe.GapStreamReplaced.String()
	lossUnknown    = observe.GapUnlocatedLoss.String()
	// sourceRetired 表示旧来源代的进度已归档，不再读取，只有它的缺口仍然影响窗口。
	sourceRetired = observe.GapSourceRetired.String()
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
	// PartitionGapEnd 是认不出设备的缺口界限，也记下上一版本的写入，GapEnd 为零时不生效。GapEnd 记录任何缺口，供排查和上一版本使用。
	PartitionGapEnd time.Time
	// ScopedAt 由能区分设备缺口的版本随 UpdatedAt 一起写入，两者不同说明最后写入的是上一版本。
	ScopedAt, UpdatedAt time.Time

	lost      []uint64
	unlocated bool
	// wide 是本次新登记的影响整个来源的缺口，提交后计入指标。
	wide []observe.GapReason
}

type serialRange struct{ First, Last uint64 }

// lose 登记一段缺口。located 表示已按设备登记，此时只留下记录，不影响同分区的其他设备。
func (p *sourceRow) lose(first, last uint64, at time.Time, reason observe.GapReason, located bool) {
	if first == 0 || first > last {
		return
	}
	if p.GapEnd.IsZero() && p.PartitionGapEnd.Before(at) {
		// 上一版本的副本在第一个缺口之前已经全部退出，没有停止判断过。
		p.PartitionGapEnd = time.Time{}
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
	end := at.Add(clockMargin)
	if p.GapEnd.Before(end) {
		p.GapEnd, p.GapReason = end, reason.String()
	}
	if !located {
		p.PartitionGapEnd = later(p.PartitionGapEnd, end)
		p.wide = append(p.wide, reason)
	}
}

// resolve 把上一版本最近一次写入并入整个分区的界限。上一版本发现缺口就停止判断，并直接确认这些上报，不留下记录，
// 所以它写入之后的两个巡检周期内都不能当作完整。本版本每次写入都要保存结果，写入之后就看不出之前是谁写的。
func (p *sourceRow) resolve() time.Time {
	if p.UpdatedAt.Equal(p.ScopedAt) {
		return p.PartitionGapEnd
	}
	return later(p.PartitionGapEnd, p.UpdatedAt.Add(legacyWindow))
}

// boundary 返回影响整个分区的缺口界限。没有缺口时上一版本照常判断，没有需要排除的时段。
func (p *sourceRow) boundary() time.Time {
	if p.GapEnd.IsZero() {
		return time.Time{}
	}
	return p.resolve()
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// advance 只合并本批有最终处置的序号。保留前序缺位，不能用并发批次的最大位置跨过待处理消息。
func (p *sourceRow) advance(in []wf.SourceReceipt, at time.Time) error {
	return p.receipts(in, at, observe.GapDeadLetter)
}

func (p *sourceRow) receipts(in []wf.SourceReceipt, at time.Time, reason observe.GapReason) error {
	known, err := p.ahead()
	if err != nil {
		return err
	}
	spans := known
	for _, v := range in {
		if v.Sequence == 0 || v.Sequence > math.MaxInt64 {
			return corrupt()
		}
		if p.disposed(known, v.Sequence) {
			continue
		}
		if v.Lost {
			p.lose(v.Sequence, v.Sequence, at, reason, v.Owner.DeviceID != "")
		}
		spans = append(spans, serialRange{v.Sequence, v.Sequence})
	}
	return p.merge(spans)
}

// ahead 返回 Completed 之后已有处置记录的位置。
func (p *sourceRow) ahead() ([]serialRange, error) {
	var spans []serialRange
	if err := json.Unmarshal(p.Sparse, &spans); err != nil {
		return nil, corrupt()
	}
	return spans, nil
}

// disposed 返回一个位置是否已有处置记录，ahead 是 Completed 之后的记录。
func (p *sourceRow) disposed(ahead []serialRange, seq uint64) bool {
	_, found := slices.BinarySearchFunc(ahead, seq, containsSerial)
	return found || seq <= p.Completed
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
		p.lose(p.Completed+1, now.FirstSeq-1, now.CheckedAt, observe.GapRetention, false)
		p.Completed = now.FirstSeq - 1
	}
	if now.AckFloor > p.Completed {
		p.lose(p.Completed+1, now.AckFloor, now.CheckedAt, observe.GapMissingProof, false)
		p.Completed = now.AckFloor
	}
	positions := make([]wf.SourceReceipt, 0, len(now.lost))
	for _, seq := range now.lost {
		positions = append(positions, wf.SourceReceipt{Sequence: seq, Lost: true})
	}
	return p.receipts(positions, now.CheckedAt, observe.GapBrokerLoss)
}

// 共用流只在上次明确有未决投递、这段记录已全部过期且无确认进展时记录疑似缺口。
func (p *sourceRow) inspectFiltered(now sourceRow) {
	if (p.Pending > 0 || p.Unacked > 0) && now.FirstSeq > p.TailSeq && now.AckFloor <= p.AckFloor {
		p.lose(p.AckFloor+1, p.TailSeq, now.CheckedAt, observe.GapFilteredRetention, false)
	}
	for _, seq := range now.lost {
		if seq > p.GapLast || seq < p.GapFirst {
			p.lose(seq, seq, now.CheckedAt, observe.GapBrokerLoss, false)
		}
	}
}

// replace 封存整个来源的进度。
func (p *sourceRow) replace(at time.Time, reason observe.GapReason) {
	p.lose(1, max(1, p.Completed, p.TailSeq), at, reason, false)
	p.GapReason, p.CheckedAt = reason.String(), at
}

func (p *sourceRow) retired() bool { return p.GapReason == sourceRetired }

// retire 结束现有的进度，用于归档旧来源代和恢复封存的来源。
// 最近一次核对之后的上报不能证明已经处理，到此刻为止全部记为缺口。
func (p *sourceRow) retire(at time.Time) {
	if p.GapStart.IsZero() {
		p.GapStart = p.CheckedAt
	}
	next := p.Completed + 1
	if p.GapFirst == 0 {
		p.GapFirst = next
	}
	p.GapLast = max(p.GapLast, p.TailSeq, next)
	// 新界限必须晚于原有界限。已经从原界限之后计时的窗口，才会作废按旧流固定的截点。
	if end := at.Add(clockMargin); end.After(p.PartitionGapEnd) {
		p.PartitionGapEnd = end
	} else {
		p.PartitionGapEnd = p.PartitionGapEnd.Add(time.Microsecond)
	}
	p.GapEnd, p.GapReason = later(p.GapEnd, p.PartitionGapEnd), sourceRetired
	p.wide = append(p.wide, observe.GapSourceRetired)
}

// renew 把归档的进度换成新来源代的流。序号重新开始，只保留缺口的时段。
func (p *sourceRow) renew(since, at time.Time) {
	*p = sourceRow{
		StreamSince: since, CheckedAt: at, Sparse: []byte("[]"),
		GapStart: p.GapStart, GapEnd: p.GapEnd, GapReason: sourceRenewed,
		PartitionGapEnd: p.PartitionGapEnd, wide: p.wide,
	}
}

// recover 解除封存，到此刻为止全部记为缺口。流已经更换时换成现有流，没有更换时保留不超过现有流末尾的位置。
// 超过末尾的位置来自连错的另一套 NATS，留下来会把以后相同序号的上报当成已经处理。
func (p *sourceRow) recover(now sourceRow, at time.Time) error {
	p.retire(at)
	if !p.StreamSince.Equal(now.StreamSince) {
		p.renew(now.StreamSince, at)
	} else if err := p.truncate(now.TailSeq); err != nil {
		return err
	}
	p.CheckedAt, p.GapReason = at, sourceRecovered
	return nil
}

// truncate 舍弃超过 tail 的处置记录。
func (p *sourceRow) truncate(tail uint64) error {
	spans, err := p.ahead()
	if err != nil {
		return err
	}
	p.Completed = min(p.Completed, tail)
	kept := spans[:0]
	for _, s := range spans {
		if s.First <= tail {
			kept = append(kept, serialRange{s.First, min(s.Last, tail)})
		}
	}
	return p.merge(kept)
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
		reason := observe.GapStreamReplaced
		if now.unlocated {
			reason = observe.GapUnlocatedLoss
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

func (p *sourceRow) check(target uint64) wf.SourceCheck {
	return wf.SourceCheck{Target: target, Pending: p.Completed < target, GapEnd: p.boundary()}
}
