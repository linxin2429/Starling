package dlq

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// BatchItem 是一条预先审计的重放记录。
type BatchItem struct {
	Replay
	MID, Subject string
}

// Prepared 是事务外准备好的结果。事务内按租户写审计，并把同一批序号保存在检查点。
type Prepared struct {
	Checkpoint Checkpoint
	Result     Result
	Progress   int
	Audits     map[string][]BatchItem
	Done       bool
}

// Finalize 只删除已成功提交计数的消息，保留已审计但未提交结果的一批。
func (u *Usecase) Finalize(ctx context.Context, cp Checkpoint) error {
	for _, seq := range cp.Published {
		if err := u.stream.Delete(ctx, seq); err != nil && !errors.Is(err, biz.ErrDLQMessageNotFound) {
			u.metrics.Operation(ctx, "delete", "failed")
			return unavailable(err)
		}
	}
	return nil
}

// Prepare 处理上一事务提交的批次，并准备下一批审计。调用失败或结果未提交可安全重做。
func (u *Usecase) Prepare(ctx context.Context, t *Task) (*Prepared, error) {
	cp := t.Checkpoint
	if err := u.Finalize(ctx, cp); err != nil {
		return nil, err
	}
	p := &Prepared{
		Checkpoint: Checkpoint{Cursor: cp.Cursor},
		Result:     t.Result,
		Audits:     make(map[string][]BatchItem),
	}
	p.Result.RejectedMessages = slices.Clone(t.Result.RejectedMessages)
	if len(cp.Planned) == 0 && cp.Cursor >= t.Params.LastSequence {
		p.Done = true
		return p, nil
	}
	for _, item := range cp.Planned {
		if err := u.replayPlanned(ctx, t.Params, item, p); err != nil {
			return nil, err
		}
	}
	if err := u.plan(ctx, t.Params, p); err != nil {
		return nil, err
	}
	p.Progress = int(min(99, 100*p.Result.processed()/t.Params.Total))
	return p, nil
}

func (u *Usecase) replayPlanned(ctx context.Context, params Params, item Replay, p *Prepared) error {
	m, err := u.stream.Get(ctx, item.Sequence)
	switch {
	case errors.Is(err, biz.ErrDLQMessageNotFound):
		p.Result.Skipped++
		return nil
	case err != nil:
		return unavailable(err)
	}
	record := Audit{Message: m.Metadata, ReplayCount: item.N, Creator: &params.Creator}
	if m.VerificationErr != nil {
		u.observe(ctx, "replay", false, m.VerificationErr)
		return u.failed(ctx, record, "replay_failed", m.VerificationErr)
	}
	if !item.matches(m, params.Consumer) {
		return u.reject(ctx, p, m, params)
	}
	dup, err := u.publish(ctx, m, item.N)
	u.observe(ctx, "replay", dup, err)
	if err != nil {
		return u.failed(ctx, record, "replay_failed", err)
	}
	p.Result.Replayed++
	p.Checkpoint.Published = append(p.Checkpoint.Published, item.Sequence)
	return nil
}

// 浏览结果中的可重放标志仅用于展示，发布以本次重新读取的消息为准。
func (item Replay) matches(m *Message, c Consumer) bool {
	return m.Consumer == c && m.Sequence == item.Sequence && m.CheckReplay() == nil && m.ReplayCount+1 == item.N
}

func (u *Usecase) reject(ctx context.Context, p *Prepared, m *Message, params Params) error {
	record := Audit{Message: m.Metadata, Creator: &params.Creator}
	err := u.failed(ctx, record, "replay_failed", biz.ErrDLQMessageNotReplayable)
	if errors.Is(err, biz.ErrUnavailable) {
		return err
	}
	u.metrics.Operation(ctx, "replay", "failed")
	p.Result.Rejected++
	if len(p.Result.RejectedMessages) < 20 {
		p.Result.RejectedMessages = append(p.Result.RejectedMessages, m.Name())
	}
	return nil
}

func (u *Usecase) plan(ctx context.Context, params Params, p *Prepared) error {
	cp := &p.Checkpoint
	for i := 0; i < u.stepSize && cp.Cursor < params.LastSequence; i++ {
		m, err := u.stream.Next(ctx, params.Consumer, cp.Cursor+1)
		if errors.Is(err, biz.ErrDLQMessageNotFound) || (err == nil && m.Sequence > params.LastSequence) {
			cp.Cursor = params.LastSequence
			break
		}
		if err != nil {
			return unavailable(err)
		}
		cp.Cursor = m.Sequence
		switch {
		case params.Start != nil && m.CreateTime.Before(*params.Start):
			p.Result.Skipped++
		case m.VerificationErr != nil:
			return m.VerificationErr
		case m.Consumer != params.Consumer || m.CheckReplay() != nil:
			if err := u.reject(ctx, p, m, params); err != nil {
				return err
			}
		default:
			item := Replay{Sequence: m.Sequence, N: m.ReplayCount + 1}
			cp.Planned = append(cp.Planned, item)
			tenant := cmp.Or(m.Tenant, u.platform)
			p.Audits[tenant] = append(p.Audits[tenant], BatchItem{Replay: item, MID: m.MID, Subject: m.Subject})
		}
	}
	if cp.Cursor >= params.LastSequence {
		// next_by_subj 会越过读取前就被删除或过期的消息。到达创建上界后补记这部分跳过数。
		unseen := params.Total - p.Result.processed() - int64(len(cp.Planned))
		p.Result.Skipped += max(0, unseen)
	}
	return nil
}
