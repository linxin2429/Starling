package biz

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
)

func (u *UseCase) permission(ctx context.Context, c Command) (DispatchPermit, Product, Outcome) {
	if !u.ruleAllowed(c.TenantID) || c.ruleBlocked() || u.Rules == nil {
		return DispatchPermit{}, Product{}, Outcome{Result: RuleDenied}
	}
	until := u.Clock.Now().Add(u.opts.DispatchTTL)
	ctx, cancel := context.WithTimeout(ctx, u.opts.DispatchTTL)
	defer cancel()
	remote, err := u.Rules.Permit(ctx, c)
	if err != nil {
		return DispatchPermit{}, Product{}, permissionError(err)
	}
	if until.Before(remote.Until) {
		remote.Until = until
	}
	d, p, err := u.ruleDevice(ctx, c.device(), c.Rule.Grant)
	if err != nil {
		return DispatchPermit{}, Product{}, permissionError(err)
	}
	if d.Name != c.DeviceName || p.ProductKey != c.ProductKey || !c.currentFormat(p) {
		return DispatchPermit{}, Product{}, Outcome{Result: RuleDenied}
	}
	if !u.Clock.Now().Before(remote.Until) || ctx.Err() != nil || remote.CanDispatch == nil || !remote.CanDispatch() {
		return DispatchPermit{}, Product{}, Outcome{Result: Transient}
	}
	return remote, p, Outcome{}
}

func (c Command) currentFormat(p Product) bool {
	if c.Type != Custom {
		return (c.Type == Raw) == p.Raw && (c.NumericID != 0) == p.Numeric
	}
	_, sel := c.selection()
	if len(sel.Identifiers) != 1 {
		return false
	}
	for _, filter := range p.Subscriptions {
		if topic.MatchFilter(filter, sel.Identifiers[0]) {
			return true
		}
	}
	return false
}

func permissionError(err error) Outcome {
	switch {
	case errors.Is(err, ErrEpochRegression):
		return Outcome{Result: RuleEpochRegression}
	case errors.Is(err, ErrRuleRevoked):
		return Outcome{Result: RuleDenied}
	default:
		return Outcome{Result: Transient}
	}
}

func (u *UseCase) rulePayload(ctx context.Context, job *dispatch) ([]byte, Outcome) {
	c := job.command
	approval, err := u.approval(c)
	if err != nil {
		return nil, Outcome{Result: RuleUnsafe}
	}
	payload := c.Payload
	if c.Type == Raw {
		encoded, out := u.encodeRaw(ctx, job)
		if out.Result != "" {
			return nil, out
		}
		if len(encoded) > MaxPayload {
			return nil, Outcome{Result: PayloadTooLarge, PayloadSize: len(encoded), Attempted: true}
		}
		if !c.preservesRaw(encoded) {
			return nil, Outcome{Result: RuleUnsafe}
		}
		payload = encoded
	}
	if approval.VerifyKey && c.Type != Custom && !rulecommand.HasBusinessKey(payload, false, c.MessageID()) {
		return nil, Outcome{Result: RuleUnsafe}
	}
	return payload, Outcome{}
}

// 当前审批清单只支持 Alink 的稳定 id、method、params 证据。不能验证的二进制编码不开放控制。
func (c Command) preservesRaw(encoded []byte) bool {
	if !rulecommand.HasBusinessKey(encoded, false, c.MessageID()) {
		return false
	}
	original, err := alink.ParseRequest(c.Payload)
	if err != nil {
		return false
	}
	wire, err := alink.ParseRequest(encoded)
	if err != nil || wire.ID != original.ID || wire.Method != original.Method ||
		wire.NoReply != original.NoReply || len(wire.Params) == 0 {
		return false
	}
	// ParseRequest 可能返回指向原始报文的切片。规范化副本，保持首次报文与设备实际字节不变。
	left, right := original.Params.Clone(), wire.Params.Clone()
	return left.Canonicalize() == nil && right.Canonicalize() == nil && bytes.Equal(left, right)
}

// offlineRule 在已有动作映射下强读来源、IAM 和当前目标。没有会话也不能跳过入队授权。
func (u *UseCase) offlineRule(ctx context.Context, job *dispatch) Outcome {
	c := job.command
	if !u.Clock.Now().Before(c.Deadline) {
		return Outcome{Result: ExpiredAck}
	}
	permit, p, out := u.permission(ctx, c)
	if out.Result == "" {
		if _, err := u.approval(c); err != nil {
			out.Result = RuleUnsafe
		} else {
			job.queuePermit, job.product = permit, p
			out.Result = NoSession
			if job.lookupErr != nil {
				out.Result = Transient
			}
		}
	}
	u.Metrics.RuleDispatch(job.trigger, string(out.Result))
	return out
}

func (u *UseCase) transmitRule(ctx context.Context, job *dispatch) Outcome {
	result := u.ruleAttempt(ctx, job)
	u.Metrics.RuleDispatch(job.trigger, string(result.Result))
	if result.Result != Transient || !result.RetryOnce || job.command.Rule.State != RuleSending {
		return result
	}
	// 仅确定没有发送时能在本轮重查会话。必须先确认上次同代未写出，再次复核并递增写出代次。
	if err := u.clearAttempt(ctx, job); err != nil {
		return Outcome{Result: RuleLost}
	}
	session, err := u.Sessions.Lookup(ctx, job.command)
	if err != nil {
		return Outcome{Result: Transient, Attempted: true}
	}
	if session.Node == "" {
		return Outcome{Result: NoSession, Attempted: true}
	}
	job.session = session
	result = u.ruleAttempt(ctx, job)
	u.Metrics.RuleDispatch("refresh", string(result.Result))
	result.Attempted = true
	return result
}

// ruleEvidence 仅允许有确定语义的网络结果解除 SENDING。新类型、空值和无法证明未写出的故障都需要对账。
func (o Outcome) ruleEvidence() Outcome {
	switch o.Result {
	case Written, NotSubscribed, RateLimitedAck, NoSession, Draining, ExpiredAck, Rejected:
		return o
	case Transient:
		if o.RetryOnce { // data 仅在无响应节点或 NATS 未连接时返回这对标志，两者都确定没有写出。
			return o
		}
		return Outcome{Result: Unknown}
	default:
		return Outcome{Result: Unknown}
	}
}

func (u *UseCase) ruleAttempt(ctx context.Context, job *dispatch) Outcome {
	c := job.command
	permit, p, out := u.permission(ctx, c)
	job.queuePermit = permit
	if out.Result != "" {
		return out
	}
	job.product = p
	payload, out := u.rulePayload(ctx, job)
	if out.Result != "" {
		return out
	}
	if c.Method == setMethod {
		newer, err := u.Store.Superseded(ctx, c)
		if err != nil {
			return Outcome{Result: Transient}
		}
		if newer {
			return Outcome{Result: Superseded}
		}
	}
	digest := sha256.Sum256(payload)
	if c.Rule.Generation > 0 && c.Rule.PayloadDigest != digest {
		return Outcome{Result: RuleUnsafe}
	}
	if out = u.beginAttempt(ctx, job, digest, permit.Until); out.Result != "" {
		return out
	}
	// CAS 事务中也可能等待行锁，提交后必须重查，绝不能延长授权的截止。
	job.newMarker = true
	outgoing := job.command
	outgoing.Payload = payload
	return u.send(ctx, outgoing, job.session, false, permit)
}

// beforeOutbound 是所有真实网络写出的最后检查点，无 I/O，也不延长任何租约。
func (c Command) beforeOutbound(ctx context.Context, now time.Time, permit DispatchPermit) Outcome {
	if c.Rule == nil || c.Rule.State != RuleSending || c.Rule.Generation < 1 || c.UnconfirmedAt.IsZero() {
		return Outcome{Result: RuleLost}
	}
	if ctx.Err() != nil || permit.CanDispatch == nil || !permit.CanDispatch() {
		return Outcome{Result: Transient}
	}
	return c.checkPermit(now, permit.Until)
}

func (c Command) checkPermit(now, until time.Time) Outcome {
	if !now.Before(c.Deadline) || !now.Before(c.Rule.ExpireAt) {
		return Outcome{Result: ExpiredAck}
	}
	if !now.Before(until) || !now.Before(c.DispatchUntil) {
		return Outcome{Result: Transient}
	}
	if !c.Rule.FirstAttemptAt.IsZero() && !now.Before(c.Rule.FirstAttemptAt.Add(dedup)) {
		return Outcome{Result: ExpiredAck, DedupCutoff: true}
	}
	return Outcome{}
}

func (m *Change) holdsRule(c Command, state WriteState) bool {
	return m.dispatchable() && m.DispatchUntil.Equal(c.DispatchUntil) && m.Rule != nil &&
		m.Rule.ActionID == c.Rule.ActionID && m.Rule.RequestHash == c.Rule.RequestHash &&
		m.Rule.Generation == c.Rule.Generation && m.Rule.State == state
}

func (u *UseCase) beginAttempt(ctx context.Context, job *dispatch, digest [32]byte, until time.Time) Outcome {
	original := job.command
	var out Outcome
	current, err := u.Store.Change(ctx, original.Ref, func(m *Change) error {
		if !m.holdsRule(original, RuleReady) || !m.UnconfirmedAt.IsZero() {
			return ErrConflict
		}
		if !u.ruleAllowed(m.TenantID) {
			out = Outcome{Result: RuleDenied}
			return nil
		}
		now := u.Clock.Now().Truncate(time.Microsecond)
		out = m.checkPermit(now, until)
		if out.Result != "" {
			return nil
		}
		r := m.mutableRule()
		r.Generation++
		r.State = RuleSending
		if r.Generation == 1 {
			r.FirstAttemptAt, r.PayloadDigest = now, digest
		} else if r.PayloadDigest != digest {
			return ErrRuleUnsafe
		}
		m.UnconfirmedAt = now
		m.emit(now)
		return nil
	})
	if err != nil {
		return Outcome{Result: RuleLost}
	}
	job.command = current
	job.command.Payload = original.Payload
	return out
}

func (u *UseCase) clearAttempt(ctx context.Context, job *dispatch) error {
	original := job.command
	current, err := u.Store.Change(ctx, original.Ref, func(m *Change) error {
		if !m.holdsRule(original, RuleSending) || !m.UnconfirmedAt.Equal(original.UnconfirmedAt) {
			return ErrConflict
		}
		m.mutableRule().State = RuleReady
		m.UnconfirmedAt = time.Time{}
		m.emit(u.Clock.Now())
		return nil
	})
	if err == nil {
		job.command = current
		job.command.Payload = original.Payload
	}
	return err
}

// settleRule 只接纳当前代次的证据。未知结果永久禁止自动重发，迟到的 WRITTEN 仅能补证。
func (m *Change) settleRule(c Command, o Outcome) bool {
	if m.Rule == nil {
		return c.Rule == nil
	}
	if c.Rule == nil || m.Rule.Generation != c.Rule.Generation || m.Rule.ActionID != c.Rule.ActionID {
		return false
	}
	if !m.DispatchUntil.Equal(c.DispatchUntil) || !m.dispatchable() {
		return o.Result == Written
	}
	if m.Rule.State != c.Rule.State || m.Rule.State != RuleSending && m.Rule.State != RuleReady {
		return false
	}
	m.clearReview()
	if m.Rule.State == RuleSending {
		if o.Result == Unknown {
			m.mutableRule().State = RuleUnknown
		} else if o.Result != Written {
			m.mutableRule().State = RuleReady
			m.UnconfirmedAt = time.Time{}
		}
	}
	return true
}
