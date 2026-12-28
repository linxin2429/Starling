package coverage

import (
	"cmp"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/google/uuid"
)

// 每个正序号一位。每次事务只向前读取最多 32 个待折叠块。
const (
	BlockBits  int64 = 8192
	BlockBytes       = BlockBits / 8
	FoldLimit  int64 = 32
)

// ErrEvidence 表示输入证据或持久化边界不满足同代连续性的要求。
var ErrEvidence = errors.New("处理凭证与已登记的物理流不一致")

// Completion 只列举实际处理成功的真实流序号，不能把区间两端视为中间已证。
type Completion struct {
	Stream      string
	Sequences   []int64
	MaxRetrySeq int64
	MaxEventSeq []int64
	Written     bool
}

// Progress 表示一条物理流已连续证实的边界和同一事务确认的下游产出上界。
type Progress struct {
	ID                         uuid.UUID
	Stream                     string
	ContiguousSeq, MaxRetrySeq int64
	MaxEventSeq                []int64
}

// Blocks 是一次锁定并更新的页。dirty 记录实际变化的页，折叠完成的旧页单独删除。
type Blocks map[int64][]byte

// Combined 按物理流聚合同批确认，同一脚本重试流上所有池共享序号空间。
func Combined(items []Completion, partitions int) ([]Completion, error) {
	grouped := make(map[string]*Completion)
	for _, v := range items {
		if !v.valid(partitions) {
			return nil, ErrEvidence
		}
		dst := grouped[v.Stream]
		if dst == nil {
			dst = &Completion{Stream: v.Stream, MaxEventSeq: make([]int64, partitions)}
			grouped[v.Stream] = dst
		}
		dst.Sequences = append(dst.Sequences, v.Sequences...)
		dst.Written = dst.Written || v.Written
		dst.MaxRetrySeq = max(v.MaxRetrySeq, dst.MaxRetrySeq)
		MergeVector(dst.MaxEventSeq, v.MaxEventSeq)
	}
	out := make([]Completion, 0, len(grouped))
	for _, v := range grouped {
		slices.Sort(v.Sequences)
		v.Sequences = slices.Compact(v.Sequences)
		out = append(out, *v)
	}
	slices.SortFunc(out, func(a, b Completion) int { return cmp.Compare(a.Stream, b.Stream) })
	return out, nil
}

func (v Completion) valid(partitions int) bool {
	if partitions <= 0 || v.Stream == "" || v.MaxRetrySeq < 0 || len(v.Sequences) == 0 ||
		len(v.MaxEventSeq) != partitions && len(v.MaxEventSeq) != 0 {
		return false
	}
	var last int64
	for _, seq := range v.Sequences {
		if seq <= last {
			return false
		}
		last = seq
	}
	return len(v.MaxEventSeq) == 0 || slices.Min(v.MaxEventSeq) >= 0
}

// MergeVector 按分区分别取大。调用者已校验分区数相同。
func MergeVector(dst, src []int64) bool {
	changed := false
	for i, v := range src {
		if dst[i] < v {
			dst[i] = v
			changed = true
		}
	}
	return changed
}

// Covers 核实所有分区连续达到固定目标，拒绝空目标和分区数不匹配。
func Covers(prefix, target []int64) bool {
	if len(prefix) != len(target) || len(prefix) == 0 {
		return false
	}
	for i, v := range target {
		if v < 0 || prefix[i] < v {
			return false
		}
	}
	return true
}

// Pages 返回需在连续折叠区间之外补读的块，序号已排序。旧前缀重投不触碰已删除的页。
func (p Progress) Pages(batch Completion) []int64 {
	var pages []int64
	for _, s := range batch.Sequences {
		no := (s - 1) / BlockBits
		if no >= p.ContiguousSeq/BlockBits+FoldLimit && (len(pages) == 0 || no != pages[len(pages)-1]) {
			pages = append(pages, no)
		}
	}
	return pages
}

// Sequence 转换 JetStream 序号，超出主库 BIGINT 范围时返回非法序号零。
func Sequence(v uint64) int64 {
	if v > math.MaxInt64 {
		return 0
	}
	return int64(v)
}

func (b Blocks) valid() bool {
	for _, page := range b {
		if int64(len(page)) != BlockBytes {
			return false
		}
	}
	return true
}

// Apply 把本次确认 OR 到已经加锁的残留页，返回未完全折叠且需要写回的页。
// 成功后调用者须在同一事务删除块号小于 ContiguousSeq/BlockBits 的页。
func (p *Progress) Apply(batch Completion, pages Blocks) (dirty Blocks, changed bool, err error) {
	if p.Stream != batch.Stream || p.ContiguousSeq < 0 ||
		len(batch.MaxEventSeq) != 0 && len(batch.MaxEventSeq) != len(p.MaxEventSeq) {
		return nil, false, ErrEvidence
	}
	if !pages.valid() {
		return nil, false, ErrEvidence
	}
	dirty = make(Blocks)
	for _, s := range batch.Sequences {
		if s <= p.ContiguousSeq {
			continue
		}
		no, offset := (s-1)/BlockBits, (s-1)%BlockBits
		data := pages[no]
		if data == nil {
			data = make([]byte, BlockBytes)
			pages[no] = data
		}
		mask := byte(1 << (offset % 8))
		if data[offset/8]&mask == 0 {
			data[offset/8] |= mask
			dirty[no] = data
		}
	}
	changed = MergeVector(p.MaxEventSeq, batch.MaxEventSeq)
	next := p.fold(pages)
	changed = changed || next != p.ContiguousSeq || batch.MaxRetrySeq > p.MaxRetrySeq || len(dirty) != 0
	p.ContiguousSeq = next
	p.MaxRetrySeq = max(p.MaxRetrySeq, batch.MaxRetrySeq)
	for no := range dirty {
		if no < next/BlockBits {
			delete(dirty, no)
		}
	}
	return dirty, changed, nil
}

func (p Progress) fold(pages Blocks) int64 {
	n := p.ContiguousSeq
	for range FoldLimit {
		if n == math.MaxInt64 {
			return n
		}
		page := pages[n/BlockBits]
		if page == nil {
			return n
		}
		start := n % BlockBits
		first := start / 8
		for i, v := range page[first:] {
			if i == 0 {
				v |= byte((1 << (start % 8)) - 1)
			}
			if v != 0xff {
				return n - start + (first+int64(i))*8 + int64(bits.TrailingZeros8(^v))
			}
		}
		if n-start > math.MaxInt64-BlockBits {
			return math.MaxInt64
		}
		n = n - start + BlockBits
	}
	return n
}

// Missing 精确计算目标范围内未置位的位置数，已证的前缀无须保存位图。
func (p Progress) Missing(target int64, pages Blocks) int64 {
	missing := target - p.ContiguousSeq
	if missing <= 0 {
		return 0
	}
	for no, page := range pages {
		base := no * BlockBits
		if base >= target || no < p.ContiguousSeq/BlockBits {
			continue
		}
		start, end := max(int64(0), p.ContiguousSeq-base), min(BlockBits, target-base)
		for i, v := range page {
			pos := int64(i) * 8
			if pos+8 <= start || pos >= end {
				continue
			}
			if pos < start {
				v &= byte(0xff << (start - pos))
			}
			if pos+8 > end {
				v &= byte(0xff >> (pos + 8 - end))
			}
			missing -= int64(bits.OnesCount8(v))
		}
	}
	return missing
}
