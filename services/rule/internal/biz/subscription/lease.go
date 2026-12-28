package subscription

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"math"
	"slices"
	"time"
)

// NewToken 签发 256 位随机票据或回执令牌，只允许摘要持久化。
func NewToken() (string, Hash) {
	var b [32]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read 从 Go 1.24 起不会返回错误。
	return base64.RawURLEncoding.EncodeToString(b[:]), sha256.Sum256(b[:])
}

// TokenDigest 严格解码不带填充的 Base64URL 令牌，禁止多个编码指向同一凭据。
func TokenDigest(token string) (Hash, error) {
	if len(token) != 43 {
		return Hash{}, ErrInvalid
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(b) != 32 {
		return Hash{}, ErrInvalid
	}
	return sha256.Sum256(b), nil
}

// Batch 是一次领取的有限结果。暂时不可读的索引和永久缺口使用不同状态。
type Batch struct {
	State                                 string
	Generation, Committed, Tail, Earliest int64
	RetryAfter                            time.Duration
	Gap                                   *Gap
	Messages                              []Delivery
}

// Delivery 只包含获准交付的投影及本次领取凭据。
type Delivery struct {
	MessageID              string
	Position, Schema       int64
	EventTime, PublishTime time.Time
	ContentType            string
	Payload                []byte
	Count                  int32
	Until                  time.Time
	Token                  string
}

// Candidate 在领取事务内核对原位置与租约代次，不能把竞争失败的结果返回客户。
type Candidate struct {
	Entry   Entry
	Attempt int64
}

// Selection 保存领取前的只读候选，缺口或连续失败由后续短事务处理。
type Selection struct {
	Items   []Candidate
	State   string
	RetryAt time.Time
	Lost    *Entry
	Cause   GapCause
	Poison  int64
}

// Missing 判定当前内容是否已超过保留边界，不因延长保留恢复先前淘汰的内容。
func (s *Snapshot) Missing(e Entry, now time.Time) GapCause {
	switch {
	case e.Missing != "":
		return e.Missing
	case e.Position < s.Head.Floor:
		return GapCount
	case !now.Before(s.Sub.Retention.Expiration(e)):
		return GapAge
	default:
		return ""
	}
}

// Select 先顺序取已有窗口中可重投的项，再将新位置纳入窗口。任何缺口都不能被跨过。
func (s *Snapshot) Select(limit int, now time.Time) Selection {
	g := s.Group
	out := Selection{State: "READY"}
	if s.CurrentGap() != nil {
		out.State = "GAP"
		return out
	}
	if g.Paused {
		out.State = "PAUSED"
		return out
	}
	through := g.Committed + min(int64(g.Window), s.Head.Tail-g.Committed)
	for pos := g.Committed + 1; pos <= through && len(out.Items) < limit; pos++ {
		if !s.next(pos, now, &out) {
			break
		}
	}
	if len(out.Items) > 0 {
		out.State = "READY"
		out.RetryAt = time.Time{}
	} else if out.State == "READY" && g.Issued-g.Committed >= int64(g.Window) {
		out.State = "WINDOW_FULL"
	}
	return out
}

func (s *Snapshot) next(pos int64, now time.Time, out *Selection) bool {
	lease := s.Leases[pos]
	if !lease.Acked.IsZero() {
		return true
	}
	if s.GapAt(pos) != nil {
		return false
	}
	e, ok := s.Entries[pos]
	// 已越过保留下界的旧位置不可能再补索引。旧版数据缺标记时同样进入缺口处置。
	if !ok && pos < s.Head.Floor {
		out.Lost, out.Cause = &Entry{Position: pos}, GapCount
		return false
	}
	if !ok || (pos <= s.Group.Issued && lease.Position == 0) {
		out.State = "INDEX_PENDING"
		return false
	}
	if cause := s.Missing(e, now); cause != "" {
		out.Lost, out.Cause = &e, cause
		return false
	}
	if !e.Ready {
		out.State = "INDEX_PENDING"
		return false
	}
	visible := lease.Visible
	if lease.Until.After(visible) {
		visible = lease.Until
	}
	if now.Before(visible) {
		if out.RetryAt.IsZero() || visible.Before(out.RetryAt) {
			out.RetryAt = visible
		}
		return true
	}
	if lease.unsuccessful() >= MaxFailures {
		out.Poison = pos
		return false
	}
	out.Items = append(out.Items, Candidate{Entry: e, Attempt: lease.Attempt})
	return true
}

// 过期与否定确认各记一次失败。撤销旧授权、重定位不计失败。
func (l Lease) unsuccessful() int32 {
	if !l.Until.IsZero() {
		return l.Failures + 1
	}
	return l.Failures
}

func (s *Snapshot) batch(state string) Batch {
	return Batch{
		State: state, Generation: s.Group.Generation, Committed: s.Group.Committed,
		Tail: s.Head.Tail, Earliest: s.Head.Earliest, Gap: s.CurrentGap(),
	}
}

func (s *Snapshot) pauseAt(pos int64, now time.Time) {
	s.Group.Paused, s.Group.Poison, s.Group.Updated = true, pos, now
	// 自动暂停保留配置修订，方便同批已经在租的消息继续确认。
}

// Allocate 在锁内重新选择并核对完整前缀。配额和成员资格已由外层同一事务复核。
func (s *Snapshot) Allocate(want Selection, deliveries []Delivery, actor Actor, now time.Time) (Batch, error) {
	if len(deliveries) > len(want.Items) || len(deliveries) > MaxBatch {
		return Batch{}, ErrInvalid
	}
	current := s.Select(max(1, len(deliveries)), now)
	if len(deliveries) == 0 {
		if len(current.Items) > 0 || current.Lost != nil || current.Poison != want.Poison {
			return Batch{}, ErrConflict
		}
		if current.Poison != 0 {
			s.pauseAt(current.Poison, now)
			current.State = "PAUSED"
		}
		b := s.batch(current.State)
		if current.RetryAt.After(now) {
			b.RetryAfter = current.RetryAt.Sub(now)
		}
		return b, nil
	}
	if !slices.Equal(current.Items, want.Items[:len(deliveries)]) {
		return Batch{}, ErrConflict
	}
	out := s.batch("READY")
	for i := range current.Items {
		candidate := &current.Items[i]
		d := deliveries[i]
		if d.Position != candidate.Entry.Position || d.MessageID != candidate.Entry.Action {
			return Batch{}, ErrConflict
		}
		if err := s.issue(&d, actor, now); err != nil {
			return Batch{}, err
		}
		out.Messages = append(out.Messages, d)
	}
	return out, nil
}

func (s *Snapshot) issue(d *Delivery, actor Actor, now time.Time) error {
	l := s.Leases[d.Position]
	if l.Count == math.MaxInt32 || l.Attempt == math.MaxInt64 {
		return ErrQuota
	}
	l.Failures = l.unsuccessful()
	l.Position, l.Recipient, l.ACL = d.Position, actor, s.Group.ACL
	l.Count++
	l.Attempt++
	l.First, l.Visible = now, time.Time{}
	l.Until = now.Add(s.Group.Lease)
	if expires := s.Sub.Retention.Expiration(s.Entries[d.Position]); expires.Before(l.Until) {
		l.Until = expires
	}
	d.Token, l.Token = NewToken()
	d.Count, d.Until = l.Count, l.Until
	s.Leases[d.Position] = l
	s.Group.Issued = max(s.Group.Issued, d.Position)
	return nil
}

// Receipt 是一个位置的客户端操作，只向内部传递令牌摘要。
type Receipt struct {
	Position int64
	Token    Hash
	Duration time.Duration
	Reason   string
}

// ReceiptResult 返回单个位置的独立结果。
type ReceiptResult struct {
	Position       int64
	Result         string
	Visible, Until time.Time
}

// ReceiptBatch 与请求顺序一致。只有最后的连续前缀才是组进度。
type ReceiptBatch struct {
	Generation, Committed int64
	Results               []ReceiptResult
}

// ValidReceipt 绑定原领取主体、密钥记录、授权代次、ACL、业务位置和令牌。
func (s *Snapshot) ValidReceipt(actor Actor, generation int64, r Receipt) bool {
	l := s.Leases[r.Position]
	match := subtle.ConstantTimeCompare(l.Token[:], r.Token[:]) == 1
	return match && r.Token != (Hash{}) && l.Position == r.Position && actor == l.Recipient &&
		generation == s.Group.Generation && s.Group.ACL == l.ACL
}
