package fleet

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/dispatch"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

type action struct {
	offset      time.Duration
	instruction *scenario.Action
	slot        *Slot
}

func (r *Runner) planActions() {
	for i := range r.sc.Actions {
		a := &r.sc.Actions[i]
		if a.Type != "disconnect" {
			continue
		}
		for j := range r.slots {
			s := &r.slots[j]
			if s.Group.Name != a.Select.Group {
				continue
			}
			if d := a.AtDevice(s.Device.Index); d >= 0 {
				s.canStop = true
				s.canFinish = s.canFinish || a.Hold.Never
				r.actions = append(r.actions, action{d, a, s})
			}
		}
	}
	slices.SortFunc(r.actions, func(a, b action) int { return cmp.Compare(a.offset, b.offset) })
}

func (r *Runner) actionsAt(ctx context.Context, offset time.Duration, resets chan<- action) error {
	for len(r.actions) > 0 && r.actions[0].offset <= offset {
		a := r.actions[0]
		r.actions = r.actions[1:]
		s := a.slot
		if s.accepted.Load() == 0 {
			continue
		}
		switch {
		case a.instruction.Mode == "mute":
			s.paused.Store(true)
			r.draining = append(r.draining, a)
		case a.instruction.Mode == "reset" && !a.instruction.Hold.Never:
			// 断开以实际关闭时刻为准，状态由 Disconnected 回调通知调度器。
			select {
			case resets <- a:
			case <-ctx.Done():
				return ctx.Err()
			}
		default:
			if err := s.breakConnection(a.instruction); err != nil {
				return err
			}
		}
		r.schedule.Enable(s.index, s.enabled())
	}
	if err := r.tryMute(offset); err != nil {
		return err
	}
	r.changeMu.Lock()
	for _, i := range r.changed {
		r.schedule.Enable(i, r.slots[i].enabled())
	}
	r.changed = r.changed[:0]
	r.changeMu.Unlock()
	return nil
}

func (r *Runner) tryMute(offset time.Duration) error {
	remaining := r.draining[:0]
	for _, a := range r.draining {
		s := a.slot
		switch {
		case s.accepted.Load() == 0 || offset-a.offset > 30*time.Second:
			s.paused.Store(false)
			r.Stats.Skipped()
		case s.submitting.Load() || s.driver.Pending():
			remaining = append(remaining, a)
		default:
			if err := s.breakConnection(a.instruction); err != nil {
				return err
			}
		}
		r.schedule.Enable(s.index, s.enabled())
	}
	r.draining = remaining
	return nil
}

func (r *Runner) drive(ctx context.Context, down *dispatch.Runner, q *queues) error {
	clk := r.deps.Clock
	origin := r.Manifest.Phases[0].StartMS
	for i, p := range r.Manifest.Phases {
		r.phase.Store(int32(i))
		ratio := *r.sc.Phases[i].LoadRatio
		for ms := p.StartMS; ms < p.EndMS; ms += load.Slice.Milliseconds() {
			at := time.UnixMilli(ms)
			if err := until(ctx, clk, at); err != nil {
				return err
			}
			offset := time.Duration(ms-origin) * time.Millisecond
			if err := r.actionsAt(ctx, offset, q.resets); err != nil {
				return err
			}
			span := min(load.Slice, time.Duration(p.EndMS-ms)*time.Millisecond)
			due, target := r.schedule.Step(offset, span, ratio)
			for _, index := range due {
				select {
				case q.posts[index%len(q.posts)] <- submission{index: index, phase: i, ms: ms}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			goal, issued := down.Step(ctx, i, span, ratio)
			r.Stats.Scheduled(i, ms, target, 0, goal, issued)
		}
	}
	return until(ctx, clk, time.UnixMilli(r.Manifest.EndMS))
}

func (r *Runner) send(ctx context.Context, s *Slot, phase int, offset time.Duration, at time.Time) bool {
	// 静默须等待已经开始的提交以及 SDK 中的在途消息全部结束。
	if s.canStop {
		s.submitting.Store(true)
		defer s.submitting.Store(false)
	}
	if !s.enabled() || ctx.Err() != nil {
		return false
	}
	m := s.generator.Scheduled(offset, at.UnixMilli(), r.deps.Clock.Now().UnixMilli())
	if m.Kind == load.Reply && r.balances[s.Device.Group].Consume() {
		return true
	}
	n := r.samples.Add(1)
	sampled := n%10000 == 0 || m.PlannedMS != 0 && n == 1
	lag := max(0, r.deps.Clock.Since(at))
	err := s.driver.Submit(ctx, phase, m, sampled)
	if m.PlannedMS == 0 {
		r.Stats.Lag(phase, lag)
		r.deps.Metrics.Lag(lag)
	}
	if err != nil {
		if ctx.Err() == nil {
			r.Stats.Check("records", false)
		}
		return false
	}
	return true
}
