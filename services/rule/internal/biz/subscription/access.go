package subscription

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func (s *Service) record(ctx context.Context, op, result string) {
	if s.metrics != nil {
		s.metrics.SubRequest(ctx, op, result)
	}
}

func (s *Service) observe(ctx context.Context, op string, err error) {
	if err == nil {
		s.record(ctx, op, "ok")
		return
	}
	result := "error"
	switch {
	case errors.Is(err, ErrTicket), errorx.IsReason(err, ErrDenied.Reason()), errors.Is(err, ErrNotFound):
		result = "denied"
	case errors.Is(err, ErrQuota):
		result = "slow"
	case errors.Is(err, ErrConflict):
		result = "conflict"
	}
	s.record(ctx, op, result)
}

// access 在使用外部资源前先按对象和组权限检查，避免借未授权路径枚举组及其来源。
func (s *Service) access(ctx context.Context, cmd *Command, operation string) (*Snapshot, Permit, error) {
	if !cmd.Actor.App || !cmd.Actor.valid(cmd.Key) || cmd.Key.Group == "" {
		return nil, Permit{}, ErrDenied
	}
	if !s.gate.access(cmd) {
		return nil, Permit{}, ErrDenied
	}
	st, err := s.db.Get(ctx, cmd.Query)
	if err != nil {
		return nil, Permit{}, err
	}
	if err := st.member(cmd); err != nil {
		return nil, Permit{}, err
	}
	permissions := st.Sub.Permissions("rule:subscriptionGroup:" + operation)
	permit, err := s.auth.Check(ctx, cmd.Actor, permissions)
	if err != nil {
		if errorx.IsReason(err, ErrDenied.Reason()) {
			if releaseErr := s.releaseDenied(ctx, cmd, st, operation); releaseErr != nil {
				return nil, Permit{}, ErrDenied.WithCause(errors.Join(err, releaseErr))
			}
		}
		return nil, Permit{}, err
	}
	if !cmd.Actor.accepts(permit.Actor) || !permit.Current() {
		return nil, Permit{}, ErrDenied
	}
	cmd.Actor = permit.Actor
	cmd.ACL, cmd.Generation = st.Group.ACL, st.Group.Generation
	if cmd.Revision == 0 {
		cmd.Revision = st.Group.Revision
	}
	permit.binding = *cmd
	return st, permit, nil
}

// 单个操作未经授予不能证明领取或签票资格已撤销。HTTP 请求没有原代次时，只能复核
// 已锁定到相同 APP、密钥及应用修订的存量租约，禁止按应用通配回收重新授权后的凭据。
func (s *Service) releaseDenied(ctx context.Context, cmd *Command, st *Snapshot, operation string) error {
	actors := make(map[Actor]bool)
	if cmd.Actor.Epochs.Valid() {
		actors[cmd.Actor] = true
	} else if cmd.Actor.Epochs == (Epochs{}) {
		now := s.now()
		for pos := range st.Leases {
			l := st.Leases[pos]
			if l.Live(now) && cmd.Actor.accepts(l.Recipient) {
				actors[l.Recipient] = true
			}
		}
	}
	for who := range actors {
		revoked := s.revoked(ctx, cmd.Actor, who, &st.Sub, operation)
		if !revoked.Leases && !revoked.Tickets {
			continue
		}
		if err := s.db.Release(ctx, cmd.Key, who, revoked); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) revoked(ctx context.Context, caller, who Actor, sub *Subscription, operation string) Revocation {
	denied := func(op string) bool {
		if caller == who && operation == op {
			return true
		}
		_, err := s.auth.Check(ctx, who, sub.Permissions("rule:subscriptionGroup:"+op))
		// 依赖不可判定时保留原件，由后续强复核处理。
		return errorx.IsReason(err, ErrDenied.Reason())
	}
	leases := denied("pull")
	tickets := (leases || operation == "issueTicket") && denied("issueTicket")
	return Revocation{Leases: leases, Tickets: tickets}
}

func (a Actor) accepts(checked Actor) bool {
	if !checked.Epochs.Valid() {
		return false
	}
	if a.Epochs == (Epochs{}) {
		a.Epochs = checked.Epochs
	}
	return a == checked
}

func (s *Snapshot) member(cmd *Command) error {
	if s.Sub.ID != cmd.Key.Subscription || s.Group.ID != cmd.Key.Group || !slices.Contains(s.Group.Apps, cmd.Actor.ID) {
		return ErrNotFound
	}
	if !s.Sub.Enabled && cmd.Method != "stats" {
		return ErrDisabled
	}
	if cmd.ACL != 0 && cmd.ACL != s.Group.ACL {
		return ErrDenied
	}
	if cmd.Generation != 0 && cmd.Generation != s.Group.Generation {
		return ErrConflict
	}
	if cmd.Revision > 0 && cmd.Revision != s.Group.Revision {
		return ErrConflict
	}
	if s.Group.Paused && !slices.Contains([]string{"stats", "ack", "nack"}, cmd.Method) {
		return ErrPaused
	}
	return nil
}

func (s *Service) commit(ctx context.Context, cmd Command, p Permit,
	apply func(*Snapshot) (Reply, error),
) (Reply, error) {
	return s.db.Commit(ctx, cmd, func(st *Snapshot) (Reply, error) {
		if err := st.member(&cmd); err != nil {
			return Reply{}, err
		}
		if !s.gate.access(&cmd) {
			return Reply{}, ErrDenied
		}
		if !p.Current() {
			return Reply{}, ErrUnavailable
		}
		return apply(st)
	})
}

// Stats 返回同一快照下的公开组信息，严禁向应用返回其他成员或租约信息。
func (s *Service) Stats(ctx context.Context, cmd Command) (GroupView, Stats, time.Time, error) {
	cmd.Method = "stats"
	var st *Snapshot
	var err error
	now := s.now()
	if cmd.Actor.App {
		st, _, err = s.access(ctx, &cmd, "read")
	} else {
		st, err = s.Read(ctx, cmd.Actor, cmd.Query)
	}
	if err != nil {
		return GroupView{}, Stats{}, time.Time{}, err
	}
	if !st.AsOf.IsZero() {
		now = st.AsOf
	}
	view := st.View()
	view.Group.Apps = nil
	return view, st.Describe(now), now, nil
}

// Issue 将票据绑定到已核验的来源地址，先登记定位再事务提交一次性凭据。
func (s *Service) Issue(ctx context.Context, cmd Command, ip string) (out Reply, err error) {
	defer func() { s.observe(ctx, "ticket", err) }()
	if cmd.Revision <= 0 || ip == "" {
		return Reply{}, ErrInvalid
	}
	cmd.Method = "issue_ticket"
	st, p, err := s.access(ctx, &cmd, "issueTicket")
	if err != nil {
		return Reply{}, err
	}
	if st.CurrentGap() != nil {
		return Reply{}, ErrPaused
	}
	now := s.now()
	token, digest := NewToken()
	ticket := Ticket{
		Key: cmd.Key, Actor: cmd.Actor, ID: idgen.NewV7At(now).String(), Token: digest,
		Source: sha256.Sum256([]byte(ip)), Revision: cmd.Revision, ACL: cmd.ACL, Generation: cmd.Generation,
		Expires: earlier(now.Add(TicketTTL), p.Expires),
	}
	if err := s.locator.Put(ctx, ticket); err != nil {
		return Reply{}, err
	}
	result, err := s.commit(ctx, cmd, p, func(current *Snapshot) (Reply, error) {
		if current.CurrentGap() != nil || !s.now().Before(ticket.Expires) {
			return Reply{}, ErrConflict
		}
		current.Ticket = ticket
		return Reply{Ticket: token, View: current.View(), Expires: ticket.Expires}, nil
	})
	if err != nil {
		return Reply{}, err
	}
	if !s.Writable(p) || !s.now().Before(ticket.Expires) {
		return Reply{}, ErrUnknown
	}
	return result, nil
}

func earlier(end, limit time.Time) time.Time {
	if !limit.IsZero() && limit.Before(end) {
		return limit
	}
	return end
}

// Open 按指定路径、来源与一次性票据建连，只有事务条件消费成功才能返回会话。
func (s *Service) Open(ctx context.Context, key Key, ip, token string) (session Session, permit Permit, err error) {
	defer func() { s.observe(ctx, "connect", err) }()
	digest, err := TokenDigest(token)
	if err != nil || ip == "" || key.Tenant != "" {
		return Session{}, Permit{}, ErrTicket
	}
	tenant, id, err := s.locator.Find(ctx, digest)
	if err != nil {
		return Session{}, Permit{}, err
	}
	key.Tenant = tenant
	q := Query{Key: key, Ticket: digest, Method: "open"}
	snap, err := s.db.Get(ctx, q)
	if err != nil {
		return Session{}, Permit{}, ticketError(err)
	}
	t := snap.Ticket
	if t.ID != id || t.Key != key || t.Token != digest || t.Source != sha256.Sum256([]byte(ip)) ||
		!s.now().Before(t.Expires) || !t.Actor.Epochs.Valid() {
		return Session{}, Permit{}, ErrTicket
	}
	return s.redeem(ctx, t, q)
}

func (s *Service) redeem(ctx context.Context, t Ticket, q Query) (Session, Permit, error) {
	cmd := Command{Query: q, Actor: t.Actor, Revision: t.Revision, ACL: t.ACL, Generation: t.Generation}
	_, p, err := s.access(ctx, &cmd, "issueTicket")
	if err != nil {
		return Session{}, Permit{}, ticketError(err)
	}
	end := earlier(s.now().Add(SessionTTL), p.Expires)
	slot, err := s.db.Acquire(ctx, t.Key, t.Actor, "session", end)
	if err != nil {
		return Session{}, Permit{}, err
	}
	result, err := s.commit(ctx, cmd, p, func(st *Snapshot) (Reply, error) {
		if st.Ticket != t || !s.now().Before(t.Expires) || st.CurrentGap() != nil {
			return Reply{}, ErrTicket
		}
		return Reply{View: st.View()}, nil
	})
	if err != nil {
		s.releaseSlot(ctx, t.Key, slot)
		return Session{}, Permit{}, ticketError(err)
	}
	now := s.now()
	if !s.Writable(p) || !now.Before(end) {
		s.releaseSlot(ctx, t.Key, slot)
		return Session{}, Permit{}, ErrTicket
	}
	return Session{
		ID: idgen.NewV7At(now).String(), Ticket: t, Expires: end, Slot: slot,
		Window: result.View.Group.Window,
	}, p, nil
}

func ticketError(err error) error {
	if errorx.IsReason(err, ErrUnavailable.Reason()) {
		return err
	}
	return ErrTicket.WithCause(err)
}

// Renew 只允许原密钥和授权的同代连接续验，最晚断开时刻不变。
func (s *Service) Renew(ctx context.Context, session Session) (Permit, error) {
	if !s.now().Before(session.Expires) {
		return Permit{}, ErrTicket
	}
	cmd := session.Command("renew")
	_, p, err := s.access(ctx, &cmd, "issueTicket")
	return p, err
}

// Command 将后续帧绑定到原握手路径和授权，不接受客户自报主体。
func (ss *Session) Command(method string) Command {
	t := ss.Ticket
	return Command{
		Query: Query{Key: t.Key, Method: method}, Actor: t.Actor,
		Revision: t.Revision, ACL: t.ACL, Generation: t.Generation,
	}
}

// Close 归还握手占用的跨副本额度。此操作不改变客户的确认进度和仍在生效的内容租约。
func (s *Service) Close(ctx context.Context, session Session) {
	s.releaseSlot(ctx, session.Ticket.Key, session.Slot)
	s.record(ctx, "disconnect", "ok")
}

// 保存本次已提交的领取凭据摘要，不能用同一主体稍后重新领取的回执批准旧帧。
type deliveryClaim struct {
	receipt Receipt
	action  string
}

// CanSend 在 HTTP 和 WebSocket 写出前核对每项领取、缺口及保留边界，不延长原强复核期限。
func (s *Service) CanSend(ctx context.Context, p Permit) bool {
	if !s.Writable(p) || p.binding.Method != "pull" || len(p.claims) == 0 {
		return false
	}
	cmd := p.binding
	st, err := s.db.Get(ctx, Query{Key: cmd.Key, Method: "pull"})
	if err != nil || st.member(&cmd) != nil {
		return false
	}
	now := s.now()
	for _, claim := range p.claims {
		r := claim.receipt
		e := st.Entries[r.Position]
		if e.Action != claim.action || !st.readable(e, now) || !st.Leases[r.Position].Live(now) ||
			!st.ValidReceipt(cmd.Actor, cmd.Generation, r) {
			return false
		}
	}
	return ctx.Err() == nil && s.Writable(p)
}
