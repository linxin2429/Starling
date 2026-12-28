package subscription

import (
	"crypto/sha256"
	jsonv1 "encoding/json"
	"encoding/json/v2"
	"math"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// Initialize 在订阅头锁下确定组的真实起点。配置修订、成员授权修订和消费代次独立演进。
func (g *Group) Initialize(h Head, now time.Time) error {
	g.Defaults()
	if err := g.Validate(); err != nil {
		return err
	}
	g.ReadFloor = max(1, h.Floor, h.Earliest)
	if g.Start == "LATEST" {
		g.ReadFloor = h.Tail + 1
	}
	g.ID = idgen.NewV7At(now).String()
	g.ACL, g.Revision, g.Generation = 1, 1, 1
	g.Anchor = g.ReadFloor - 1
	g.Committed, g.Issued = g.Anchor, g.Anchor
	g.Created, g.Updated = now, now
	return nil
}

// Live 表示仍然处于有效领取期。逻辑保留、组状态和授权由调用方另行校验。
func (l Lease) Live(now time.Time) bool {
	return l.Acked.IsZero() && now.Before(l.Until)
}

// Release 撤回活跃令牌。已确认的稀疏位置与尚未到期的重投延迟必须保留。
func (l *Lease) Release() {
	l.Token = Hash{}
	l.Recipient = Actor{}
	l.Until = time.Time{}
	l.First = time.Time{}
	l.StubUntil = time.Time{}
}

// ExpireLeases 在组锁下结算已到期且未确认的领取。清空租期同时保留投递次数，
// 防止重试或 ACL 更换重复计费。保留淘汰属于缺口，不能记为消费者失败。
func (s *Snapshot) ExpireLeases(now time.Time) {
	for pos := s.Group.Committed + 1; pos <= s.Group.Issued; pos++ {
		l := s.Leases[pos]
		if !l.Acked.IsZero() || l.Until.IsZero() || now.Before(l.Until) {
			continue
		}
		if s.readable(s.Entries[pos], now) {
			l.Failures++
			if l.Failures >= MaxFailures && s.Group.Poison == 0 {
				s.pauseAt(pos, now)
			}
		}
		l.Release()
		s.Leases[pos] = l
	}
}

// ReplaceACL 使旧成员令牌在同一事务内全部失效，不重置消费代次。
func (s *Snapshot) ReplaceACL(apps []string, now time.Time) {
	if slices.Equal(s.Group.Apps, apps) {
		return
	}
	s.ExpireLeases(now)
	s.Group.ACL++
	s.Group.Apps = slices.Clone(apps)
	for pos := range s.Leases {
		l := s.Leases[pos]
		l.Release()
		s.Leases[pos] = l
	}
}

// GapAt 返回该位置尚未处置的缺口。服务按位置升序载入本代的缺口。
func (s *Snapshot) GapAt(position int64) *Gap {
	for i := range s.Gaps {
		gap := &s.Gaps[i]
		if gap.Span.From <= position && position <= gap.Span.Through &&
			gap.Generation == s.Group.Generation && gap.Resolved.IsZero() {
			return gap
		}
	}
	return nil
}

// CurrentGap 仅在首个未确认位置缺失时阻塞消费。
func (s *Snapshot) CurrentGap() *Gap {
	return s.GapAt(s.Group.Committed + 1)
}

// State 优先报告当前缺口，不会因暂停覆盖该事实。
func (s *Snapshot) State() string {
	if s.CurrentGap() != nil {
		return "GAP"
	}
	if s.Group.Paused {
		return "PAUSED"
	}
	return "ACTIVE"
}

// PendingSpans 从给定区间中扣除已连续确认与稀疏确认的全部位置。计算量只与窗口大小有关。
func (s *Snapshot) PendingSpans(span Span) []Span {
	first := max(s.Group.Committed+1, span.From)
	end := min(s.Group.Issued, span.Through)
	var out []Span
	for pos := first; pos <= end; pos++ {
		if !s.Leases[pos].Acked.IsZero() {
			if pos > first {
				out = append(out, Span{From: first, Through: pos - 1})
			}
			first = pos + 1
		}
	}
	if first <= span.Through {
		out = append(out, Span{From: first, Through: span.Through})
	}
	return out
}

// Uncovered 将已登记的缺口从一个尚未确认的连续区间扣除，避免重复计算物理淘汰。
func (s *Snapshot) Uncovered(span Span) []Span {
	first := span.From
	var out []Span
	for i := range s.Gaps {
		gap := &s.Gaps[i]
		if !gap.Resolved.IsZero() || gap.Generation != s.Group.Generation || gap.Span.Through < first {
			continue
		}
		if gap.Span.From > span.Through {
			break
		}
		if gap.Span.From > first {
			out = append(out, Span{From: first, Through: gap.Span.From - 1})
		}
		first = gap.Span.Through + 1
	}
	if first <= span.Through {
		out = append(out, Span{From: first, Through: span.Through})
	}
	return out
}

// Describe 对应同一组快照，缺口和不可见位置均不算作可重投。
func (s *Snapshot) Describe(now time.Time) Stats {
	out := s.Stats
	out.Outstanding = s.Head.Tail - s.Group.Committed
	// 数据层已计入全部落库缺口及窗口外的已知损失。窗口内按与领取一致的时刻和边界补齐。
	end := s.Group.Committed + min(int64(s.Group.Window), out.Outstanding)
	for pos := s.Group.Committed + 1; pos <= end; pos++ {
		if s.GapAt(pos) != nil || !s.Leases[pos].Acked.IsZero() {
			continue
		}
		if e, ok := s.Entries[pos]; pos < s.Head.Floor || (ok && s.Missing(e, now) != "") {
			out.Missing++
		}
	}
	for pos := range s.Leases {
		l := s.Leases[pos]
		if pos <= s.Group.Committed {
			continue
		}
		if !l.Acked.IsZero() {
			out.Outstanding--
			continue
		}
		if !s.readable(s.Entries[pos], now) {
			continue
		}
		if l.Live(now) {
			out.Inflight++
		} else if !now.Before(l.Visible) && l.unsuccessful() < MaxFailures {
			out.Retryable++
		}
	}
	return out
}

// Seek 是授权重定位所需的确认依据。
type Seek struct {
	Target, Generation           int64
	GapID                        string
	Digest                       Hash
	AcceptLoss, AcceptDuplicates bool
	Reason                       string
}

// PreviewSeek 不枚举全部历史，只展示当前连续前缀和稀疏确认的重见范围。
func (s *Snapshot) PreviewSeek(target int64) (SeekPreview, error) {
	g := s.Group
	if target < max(1, g.ReadFloor, s.Head.Floor, s.Head.Earliest) || target > s.Head.Tail+1 ||
		s.GapAt(target) != nil {
		return SeekPreview{}, ErrInvalid
	}
	out := SeekPreview{
		Generation: g.Generation, Committed: g.Committed, Tail: s.Head.Tail,
		Skipped: s.PendingSpans(Span{From: g.Committed + 1, Through: target - 1}),
	}
	if target <= g.Committed {
		out.DuplicatePrefix = Span{From: target, Through: g.Committed}
	}
	for p := max(target, g.Committed+1); p <= g.Issued; p++ {
		if !s.Leases[p].Acked.IsZero() {
			out.Redelivered = append(out.Redelivered, p)
		}
	}
	// 绑定当前位置、配置、目标、全部稀疏确认及相关缺口，尾部新到且不影响目标的消息不要求再预览。
	data := struct {
		Group                                   string
		Revision, Generation, Committed, Target int64
		Skipped                                 []Span
		Sparse                                  []int64
		GapID                                   string
	}{g.ID, g.Revision, g.Generation, g.Committed, target, out.Skipped, out.Redelivered, ""}
	if gap := s.CurrentGap(); gap != nil {
		data.GapID = gap.ID
	}
	digest, err := checksum(data)
	out.Digest = digest
	return out, err
}

// Reposition 只在暂停或已有当前缺口时新建消费代次。后续缺口必须保留。
func (s *Snapshot) Reposition(req Seek, now time.Time) error {
	g := &s.Group
	gap := s.CurrentGap()
	if !g.Paused && gap == nil {
		return ErrConflict
	}
	if req.Generation != g.Generation || (req.GapID != "" && (gap == nil || gap.ID != req.GapID)) {
		return ErrConflict
	}
	preview, err := s.PreviewSeek(req.Target)
	if err != nil {
		return err
	}
	if preview.Digest != req.Digest || g.Generation == math.MaxInt64 {
		return ErrConflict
	}
	if !req.confirmed(preview) {
		return ErrInvalid
	}
	g.Generation++
	g.Anchor = req.Target - 1
	g.Committed, g.Issued = g.Anchor, g.Anchor
	g.Paused, g.Poison = true, 0
	clear(s.Leases)
	var next []Gap
	for i := range s.Gaps {
		previous := s.Gaps[i]
		if previous.Span.Through < req.Target || !previous.Resolved.IsZero() {
			continue
		}
		previous.ID = idgen.NewV7At(now).String()
		previous.Created = now
		previous.Generation = g.Generation
		previous.Span.From = max(previous.Span.From, req.Target)
		previous.Committed = g.Committed
		next = append(next, previous)
	}
	s.Gaps = next
	return nil
}

func (req Seek) confirmed(p SeekPreview) bool {
	if req.Reason == "" || (len(p.Skipped) > 0 && !req.AcceptLoss) {
		return false
	}
	return req.AcceptDuplicates || (p.DuplicatePrefix.From == 0 && len(p.Redelivered) == 0)
}

// PreviewRetention 将预览绑定到订阅、配置、实际影响和拟议的双重保留上限。
func (s *Snapshot) PreviewRetention(r Retention) (RetentionPreview, error) {
	if !r.Valid() {
		return RetentionPreview{}, ErrInvalid
	}
	out := s.Impact
	digest, err := checksum(struct {
		Subscription string
		Revision     int64
		Retention    Retention
		Through      int64
		Impacts      []RetentionImpact
	}{s.Sub.ID, s.Sub.Revision, r, out.Through, out.Impacts})
	out.Digest = digest
	return out, err
}

func checksum(v any) (Hash, error) {
	b, err := json.Marshal(v, json.Deterministic(true), jsonv1.FormatDurationAsNano(true))
	if err != nil {
		return Hash{}, ErrInvalid.WithCause(err)
	}
	return sha256.Sum256(b), nil
}
