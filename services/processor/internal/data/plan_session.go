package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"sync"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type planSession struct {
	owner                  *Ingest
	env                    biz.Envelope
	guard                  ingest.Guard
	envelopeDigest, digest [sha256.Size]byte
	phase                  string
	current                *biz.Decision
	buffer                 *planBuffer
	transferred            bool
}

// OpenPartition 仅普通首次上报共享分区读结果，不共用头、候选或发布许可。
func (i *Ingest) OpenPartition(ctx context.Context, partition int) biz.OpenPlan {
	read := func() (ingest.Guard, error) {
		g, err := i.guard(ctx, partition)
		if err != nil {
			return ingest.Guard{}, i.failure(err)
		}
		return g, nil
	}
	shared := sync.OnceValues(read)
	var probe ingressProbe
	return func(e biz.Envelope) (biz.PlanSession, *biz.Decision, error) {
		if !i.validEnvelope(&e) || e.Delivery.Partition != partition {
			return nil, nil, biz.ErrEnvelopeInvalid
		}
		if i.unavailable() {
			return nil, nil, biz.ErrProcessing
		}
		// 重放的物理位置可能刚被下一块覆盖。恢复与状态信号都用自己的读取。
		load := read
		if e.Kind == biz.Publish && !e.Retry && !e.Delivery.Replay && e.NumDelivered <= 1 {
			load = shared
		}
		g, err := load()
		if err != nil {
			return nil, nil, err
		}
		fresh, err := probe.fresh(ctx, i, g, &e)
		if err != nil {
			return nil, nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, errors.Join(biz.ErrProcessing, err)
		}
		if i.unavailable() {
			return nil, nil, biz.ErrProcessing
		}
		return i.openPosition(ctx, e, g, fresh)
	}
}

type ingressProbe struct {
	once        sync.Once
	block, high int64
	proven      bool
	err         error
}

func (p *ingressProbe) fresh(ctx context.Context, i *Ingest, g ingest.Guard, e *biz.Envelope) (bool, error) {
	n := e.Delivery.Sequence
	if n <= g.RetiredThrough || e.NumDelivered != 1 || e.Delivery.Replay || !e.PlainReport() {
		return false, nil
	}
	current := (n - 1) / g.BlockSize
	p.once.Do(func() {
		p.block = current
		p.high, p.proven, p.err = i.store.IngressProgress(ctx, g, n)
		if p.err != nil {
			i.metrics.failIngest("lookup")
			p.err = i.failure(p.err)
		}
	})
	return p.proven && p.block == current && n > p.high, p.err
}

// 缺首个决定的受控重放不得产生新资格。已关闭位置不再尝试重建其计划。
func (i *Ingest) openPosition(ctx context.Context, e biz.Envelope, g ingest.Guard, fresh bool) (
	biz.PlanSession, *biz.Decision, error,
) {
	pos := e.Delivery
	closed := pos.Sequence <= g.RetiredThrough
	if closed && !provenDuplicate(&e, g) {
		return nil, nil, biz.ErrEnvelopeInvalid
	}
	if e.Kind != biz.Publish {
		// 关闭位置禁止重新触发状态机。开放的状态信号与投递回执仍用原条件幂等处理。
		if closed {
			return nil, &biz.Decision{Kind: biz.Finished}, nil
		}
		return nil, nil, nil
	}
	s := &planSession{owner: i, env: e, guard: g, buffer: i.budget.buffer(), envelopeDigest: sha256.Sum256(e.Bytes)}
	opened := false
	defer func() {
		if !opened {
			s.Release()
		}
	}()
	if closed {
		s.current = &biz.Decision{Kind: biz.Finished}
	} else if fresh {
		s.phase = phaseIngress
		i.metrics.planFresh.Inc()
	} else if err := s.restore(ctx); err != nil {
		return nil, nil, i.failure(err)
	}
	opened = true
	return s, s.current, nil
}

func (i *Ingest) validEnvelope(e *biz.Envelope) bool {
	pos := e.Delivery
	return pos != nil && i.validPosition(pos) && len(e.Bytes) > 0 && !e.InvalidSource &&
		e.ValidIngestIdentity() && e.Retry == (pos.Pool != "") && (e.Kind == biz.Publish || !e.Retry)
}

// data-writer 在受理后保护原位置，直到重放的物理位置得到证明。
// 只有 U 本身已关闭且服务端确实重投同一次重放，才可凭关闭证明结束。
func provenDuplicate(e *biz.Envelope, guard ingest.Guard) bool {
	return !e.Delivery.Replay || !e.Retry && e.NumDelivered > 1 && e.Delivery.PhysicalSequence <= guard.RetiredThrough
}

func (i *Ingest) validPosition(pos *biz.InputPosition) bool {
	if pos.Epoch != i.cfg.Epoch || pos.Partition < 0 || pos.Partition >= i.cfg.Partitions ||
		pos.Sequence <= i.baseline.Uplink[pos.Partition].LastSeq {
		return false
	}
	if pos.Pool != "" {
		return slices.Contains(i.cfg.ScriptPools, pos.Pool) && pos.PhysicalSequence > i.baseline.ScriptRetry.LastSeq &&
			(pos.Phase == phaseDecode || pos.Phase == phaseReply) && pos.Digest != [32]byte{}
	}
	return pos.Phase == "" && pos.Digest == [32]byte{} &&
		(pos.Replay && pos.PhysicalSequence > pos.Sequence || !pos.Replay && pos.PhysicalSequence == pos.Sequence)
}

func (i *Ingest) failure(err error) error {
	if errors.Is(err, ingest.ErrCorrupt) || errors.Is(err, ingest.ErrInvalid) {
		i.metrics.failIngest("corrupt")
		return biz.ErrEventInvalid
	}
	if errors.Is(err, biz.ErrEnvelopeInvalid) || errors.Is(err, biz.ErrEventInvalid) {
		return err
	}
	if !errors.Is(err, ingest.ErrConflict) && !errors.Is(err, context.Canceled) && !errors.Is(err, errPartitionPaused) {
		i.backoff()
	}
	return errors.Join(biz.ErrProcessing, err)
}

func (s *planSession) read(ctx context.Context, phase string) (ingest.Plan, *biz.Decision, error) {
	p, ok, err := s.owner.store.Lookup(ctx, s.guard, s.env.Delivery.Sequence, phase, s.buffer.reserve)
	if err != nil {
		s.owner.metrics.failIngest("lookup")
		return ingest.Plan{}, nil, err
	}
	if !ok {
		return ingest.Plan{}, nil, nil
	}
	s.owner.metrics.planReads.WithLabelValues(partitionLabel(s.guard.Partition), "restore").Inc()
	d, err := s.decode(p, phase)
	return p, d, err
}

func (s *planSession) trustedTransfer(p ingest.Plan, d *biz.Decision) bool {
	pos := s.env.Delivery
	return d != nil && d.Kind == biz.Transfer && d.Pool == pos.Pool && p.Digest == pos.Digest
}

// 查询必要前驱期间可能已完成清理。仅对已证关闭的重复项补凭证，开放位置仍拒绝。
func (s *planSession) missingPredecessor(ctx context.Context) error {
	g, err := s.owner.guard(ctx, s.guard.Partition)
	if err != nil {
		return err
	}
	if s.env.Delivery.Sequence > g.RetiredThrough || !provenDuplicate(&s.env, g) {
		return biz.ErrEnvelopeInvalid
	}
	s.current = &biz.Decision{Kind: biz.Finished}
	return nil
}

func (s *planSession) restore(ctx context.Context) error {
	pos := s.env.Delivery
	s.phase = phaseIngress
	p, d, err := s.read(ctx, phaseIngress)
	if err != nil {
		return err
	}
	if d == nil {
		if pos.Replay || s.env.Retry {
			return s.missingPredecessor(ctx)
		}
		return nil
	}
	switch pos.Phase {
	case phaseDecode:
		if !s.trustedTransfer(p, d) {
			return biz.ErrEnvelopeInvalid
		}
		s.digest, s.phase = p.Digest, phaseDecode
		p, d, err = s.read(ctx, phaseDecode)
		if err != nil {
			return err
		}
		if d == nil {
			if pos.Replay {
				return biz.ErrEnvelopeInvalid
			}
			return nil
		}
	case phaseReply:
		if d.Kind != biz.Decided || !d.EncodeReply {
			return biz.ErrEnvelopeInvalid
		}
	}
	return s.restoreReply(ctx, p, d)
}

func (s *planSession) restoreReply(ctx context.Context, p ingest.Plan, d *biz.Decision) error {
	pos := s.env.Delivery
	s.digest = p.Digest
	if d.Kind == biz.Decided && d.EncodeReply {
		next, reply, err := s.read(ctx, phaseReply)
		if err != nil {
			return err
		}
		if reply == nil && pos.Phase == phaseReply {
			return s.missingPredecessor(ctx)
		}
		if reply != nil {
			if !s.validContinuation(d, reply) || pos.Phase == phaseDecode && reply.Kind == biz.Transfer {
				return ingest.ErrCorrupt
			}
			p, d = next, reply
		}
	}
	if pos.Phase == phaseReply {
		if !s.trustedTransfer(p, d) {
			return biz.ErrEnvelopeInvalid
		}
		d.Kind, d.Pool = biz.Encoding, ""
	}
	return s.verify(ctx, p, d)
}

func (s *planSession) validContinuation(prev, current *biz.Decision) bool {
	a, b := prev.Config, current.Config
	if prev.Reply.Topic != current.Reply.Topic || a.ScriptVersion != b.ScriptVersion ||
		a.Revision != b.Revision || a.ModelVersion != b.ModelVersion ||
		a.EffectiveThreshold() != b.EffectiveThreshold() ||
		current.EncodeReply && !bytes.Equal(prev.Reply.Payload, current.Reply.Payload) {
		return false
	}
	for index := range prev.Events {
		p := mq.Partition(prev.Events[index].DeviceID, s.owner.cfg.Partitions)
		if p >= len(current.MaxEventSeq) || current.MaxEventSeq[p] <= s.owner.baseline.Events[p].LastSeq {
			return false
		}
	}
	return true
}

func (s *planSession) verify(ctx context.Context, p ingest.Plan, d *biz.Decision) error {
	if s.owner.unavailable() {
		return biz.ErrProcessing
	}
	if err := s.owner.parts[s.guard.Partition].verify.verify(ctx, s.guard, p); err != nil {
		return err
	}
	if s.owner.unavailable() {
		return biz.ErrProcessing
	}
	s.phase, s.digest, s.current = p.Phase, p.Digest, d
	return nil
}

func (s *planSession) validReplyChoice(d *biz.Decision) bool {
	return s.current != nil && s.current.Kind == biz.Decided && s.current.EncodeReply &&
		(!s.env.Retry || d.Kind != biz.Transfer) && s.validContinuation(s.current, d)
}

func (s *planSession) selectionPhase(d *biz.Decision, reply bool) (string, error) {
	if reply {
		if !s.validReplyChoice(d) {
			return "", biz.ErrEventInvalid
		}
		return phaseReply, nil
	}
	if s.current != nil || s.env.Delivery.Replay {
		return "", biz.ErrEnvelopeInvalid
	}
	return s.phase, nil
}

// Select 同一个会话只能先选本次输入，再选应答。候选未获明确确认时由存储层取回完整赢家。
func (s *planSession) Select(ctx context.Context, d biz.Decision, reply bool) (*biz.Decision, error) {
	if s.owner.unavailable() {
		return nil, biz.ErrProcessing
	}
	phase, err := s.selectionPhase(&d, reply)
	if err != nil {
		return nil, err
	}
	candidate, chosen, err := s.prepare(ctx, phase, &d)
	if errors.Is(err, ingest.ErrCorrupt) {
		return nil, s.owner.failure(err)
	}
	if err != nil {
		return nil, err
	}
	p, err := s.selectBytes(ctx, phase, candidate.Data)
	if err != nil {
		return nil, s.owner.failure(err)
	}
	chosen, err = s.winner(p, candidate, chosen)
	if err != nil {
		return nil, s.owner.failure(err)
	}
	if reply && !s.validReplyChoice(chosen) {
		return nil, s.owner.failure(ingest.ErrCorrupt)
	}
	if err = s.verify(ctx, p, chosen); err != nil {
		return nil, s.owner.failure(err)
	}
	if chosen.Kind == biz.Finished && s.env.Simulated && d.Kind == biz.Decided {
		return &d, nil
	}
	return chosen, nil
}

// 只有明确创建成功才原样交回候选缓冲。读回内容即便相同，也必须引用经校验的那一份。
func (s *planSession) winner(p, candidate ingest.Plan, prepared *biz.Decision) (*biz.Decision, error) {
	if len(p.Data) == 0 || p.Sequence != candidate.Sequence || p.Phase != candidate.Phase ||
		sha256.Sum256(p.Data) != p.Digest {
		return nil, ingest.ErrCorrupt
	}
	if p.Digest == candidate.Digest && len(p.Data) == len(candidate.Data) && &p.Data[0] == &candidate.Data[0] {
		return prepared, nil
	}
	return s.decodeBytes(p.Data, candidate.Phase)
}

func (s *planSession) selectBytes(ctx context.Context, phase string, data []byte) (ingest.Plan, error) {
	i := s.owner
	select {
	case <-ctx.Done():
		return ingest.Plan{}, ctx.Err()
	case i.writes <- struct{}{}:
	}
	defer func() { <-i.writes }()
	if i.unavailable() {
		return ingest.Plan{}, biz.ErrProcessing
	}
	done, err := s.reservePlan(ctx, phase, len(data))
	if err != nil {
		i.metrics.failIngest("pressure")
		return ingest.Plan{}, err
	}
	defer done()
	if i.unavailable() {
		return ingest.Plan{}, biz.ErrProcessing
	}
	p := partitionLabel(s.guard.Partition)
	i.metrics.planBytes.WithLabelValues(p, phase).Add(float64(len(data)))
	i.metrics.planParts.WithLabelValues(p, phase).Add(float64(1 + (len(data)-1)/planChunkBytes))
	i.metrics.planSize.WithLabelValues(p, phase).Observe(float64(len(data)))
	plan, err := i.store.Select(ctx, s.guard, s.env.Delivery.Sequence, phase, data, func(n int) error {
		i.metrics.planReads.WithLabelValues(p, "selection").Inc()
		return s.buffer.reserve(n)
	})
	if err != nil {
		i.metrics.failIngest("selection")
		return ingest.Plan{}, err
	}
	return plan, nil
}

// Transfer 仅使用已选计划中的池、阶段与摘要。业务头和正文沿用首个上行，
// 不把重放的尝试标记或任意客户端头部复制为一次新的重放。
func (s *planSession) Transfer(ctx context.Context) (int64, error) {
	if s.owner.unavailable() {
		return 0, biz.ErrProcessing
	}
	d := s.current
	if s.transferred || d == nil || d.Kind != biz.Transfer || s.env.Retry ||
		!slices.Contains(s.owner.cfg.ScriptPools, d.Pool) {
		return 0, biz.ErrEnvelopeInvalid
	}
	s.transferred = true
	ref := ingest.RetrySource{
		Epoch: s.guard.Epoch, Partition: s.guard.Partition, Sequence: s.env.Delivery.Sequence,
		Phase: phaseDecode, Digest: s.digest,
	}
	if s.phase == phaseReply {
		ref.Phase = phaseReply
	}
	h, err := ref.Header()
	if err != nil {
		return 0, biz.ErrEnvelopeInvalid
	}
	e := s.env
	for _, k := range []string{
		mq.HeaderID, mq.HeaderSpecVersion, mq.HeaderTenant, mq.HeaderType, mq.HeaderContentType, mq.HeaderSource,
		mq.HeaderTime, mq.HeaderTraceparent, mq.HeaderTracestate,
	} {
		if values := e.Headers[k]; len(values) == 1 {
			h.Set(k, values[0])
		}
	}
	h.Set(mq.HeaderMsgID, e.MID.String())
	e.Headers = h
	result := s.owner.pub.deferEvents(ctx, []biz.Envelope{e}, d.Pool)[0]
	return result.Sequence, result.Err
}

// Release 由本批所有者调用一次。异步回调仍持有引用时继续保留预算。
func (s *planSession) Release() {
	s.current = nil
	s.buffer.release()
}
