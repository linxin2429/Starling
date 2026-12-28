package fleet

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

// Slot 保存单台设备在本次运行中的状态，跨 SDK 重连保留。
type Slot struct {
	Device               scenario.Device
	Product              *provision.Product
	Credential           *provision.Credential
	Group                *scenario.Group
	Book                 *ledger.Device
	owner                *Runner
	index                int
	canStop, canFinish   bool
	driver               Driver
	generator            load.Generator
	accepted             atomic.Int64
	paused               atomic.Bool
	submitting           atomic.Bool
	final                atomic.Bool
	mu                   sync.Mutex
	action               *scenario.Action
	resume               time.Time
	stopRun, stopReports context.CancelFunc
}

func (s *Slot) run(ctx context.Context) error {
	// 无需按设备单独停止时复用分片上下文，减少长期驻留的取消链。
	err := s.driver.Run(ctx)
	if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return nil
	}
	if err == nil && ctx.Err() == nil {
		return errors.New("设备意外结束运行")
	}
	return err
}

func (s *Slot) controlled(ctx context.Context) error {
	for ctx.Err() == nil && !s.final.Load() {
		run, stop := context.WithCancel(ctx)
		s.mu.Lock()
		s.stopRun = stop
		s.mu.Unlock()
		err := s.driver.Run(run)
		stop()
		if s.final.Load() || context.Cause(ctx) != nil {
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			break
		}
		s.mu.Lock()
		resume := s.resume
		s.resume = time.Time{}
		s.mu.Unlock()
		if resume.IsZero() {
			if err != nil {
				return err
			}
			return errors.New("设备意外结束运行")
		}
		if err := until(ctx, s.owner.deps.Clock, resume); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
	}
	return nil
}

// Metrics 返回当前运行的指标接收器。
func (s *Slot) Metrics() Metrics { return s.owner.deps.Metrics }

// Phase 返回时间片调度器当前所在的阶段。
func (s *Slot) Phase() int { return int(s.owner.phase.Load()) }

// ClockMS 采用运行时注入时钟。
func (s *Slot) ClockMS() int64 { return s.owner.deps.Clock.Now().UnixMilli() }

// Complete 提交一个已经到达最终状态的上行。
func (s *Slot) Complete(p *ledger.Flight) {
	if p.Message.PlannedMS != 0 && p.Outcome.SentMS > 0 {
		lag := time.Duration(p.Outcome.SentMS-p.Message.PlannedMS) * time.Millisecond
		s.owner.Stats.Lag(p.Phase, lag)
		s.Metrics().Lag(lag)
	}
	s.owner.Stats.Complete(s.Device.Group, s.Book, p)
	s.Metrics().Uplink(s.Group.Name, string(p.Message.Kind), p.Outcome.Result)
	if p.Outcome.RepliedMS > 0 && p.Outcome.SentMS > 0 {
		s.Metrics().Reply(s.Group.Name, time.Duration(p.Outcome.RepliedMS-p.Outcome.SentMS)*time.Millisecond)
	}
}

// Replayed 独立记录由场景而非 SDK 触发的重发。
func (s *Slot) Replayed(m load.Message) {
	s.owner.Stats.Replayed()
	s.Book.Replay(m)
	s.Metrics().Resend("scenario", 1)
}

// Unassigned 处理没有设备消息标识的透传应答。
func (s *Slot) Unassigned(code int, ambiguous bool) {
	s.owner.Stats.Unassigned(s.Phase(), s.Device.Group, code, s.ClockMS(), ambiguous)
}

// Replied 抵扣下一条同组补足应答。
func (s *Slot) Replied() { s.owner.balances[s.Device.Group].Add() }

// Failed 在未获得 CONNACK 或没有订阅完成时记录一次失败的连接尝试。
func (s *Slot) Failed(result string) { s.Metrics().Connect(s.Group.Name, result) }

// Connected 在订阅完成时以收到成功 CONNACK 的时刻记录上线。
func (s *Slot) Connected(endpoint string, acceptedMS int64) {
	if s.owner.closing.Load() {
		return
	}
	s.accepted.Store(acceptedMS)
	s.owner.online.Add(1)
	s.Metrics().Connect(s.Group.Name, "ok")
	s.Metrics().Online(s.Group.Name, 1)
	s.record(ledger.Connection{Event: "up", Target: endpoint, MS: acceptedMS, By: "sim"})
	s.changed()
}

// Disconnected 包括获得 CONNACK 后订阅失败的会话。仅主动断开或被选中不再重连时停止 SDK。
func (s *Slot) Disconnected(e ledger.Connection, acceptedMS int64) {
	online := s.accepted.Swap(0) != 0
	if online {
		s.owner.online.Add(-1)
		s.Metrics().Online(s.Group.Name, -1)
	}
	if s.owner.closing.Load() || !online && acceptedMS == 0 {
		return
	}
	if !online {
		s.record(ledger.Connection{Event: "up", Target: e.Target, MS: acceptedMS, By: "sim"})
	}
	e.Event = "down"
	s.mu.Lock()
	planned := s.action
	s.action = nil
	if planned != nil {
		e.By, e.Mode = "sim", planned.Mode
		e.Final = planned.Hold.Never
		s.resume = time.UnixMilli(e.MS).Add(planned.Hold.Draw(*s.owner.sc.Seed, s.Device.Number))
	} else if s.stayOffline() {
		e.Final = true
	}
	if e.Mode != "mute" {
		e.ClosedBy = ""
	}
	if e.Final {
		s.final.Store(true)
	}
	if e.Final || planned != nil {
		s.stopRun()
	}
	if e.Final {
		s.stopReports()
	}
	s.mu.Unlock()
	s.paused.Store(false)
	s.Metrics().Disconnect(s.Group.Name, e.By)
	s.record(e)
	s.changed()
}

func (s *Slot) stayOffline() bool {
	ratio := s.Group.Lost.StayOfflineRatio
	if ratio <= 0 {
		return false
	}
	r := rand.New(rand.NewPCG(*s.owner.sc.Seed^719, uint64(max(0, s.Device.Number)))) //nolint:gosec // G404：可复现抽样
	return r.Float64() < ratio
}

func (s *Slot) record(e ledger.Connection) {
	if e.MS >= s.owner.Manifest.EndMS {
		return
	}
	e.DeviceID = s.Credential.DeviceID
	s.owner.Stats.Connection(e)
	s.owner.deps.Connection(e)
}

func (s *Slot) changed() {
	r := s.owner
	r.changeMu.Lock()
	r.changed = append(r.changed, s.index)
	r.changeMu.Unlock()
}

func (s *Slot) enabled() bool {
	return !s.final.Load() && !s.paused.Load() && (s.owner.sc.Load.Offline != "skip" || s.accepted.Load() != 0)
}

func (s *Slot) breakConnection(a *scenario.Action) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accepted.Load() == 0 || s.final.Load() {
		return nil
	}
	s.action = a
	switch a.Mode {
	case "graceful":
		s.stopRun()
	case "reset":
		if err := s.driver.Reset(); err != nil {
			return err
		}
	case "mute":
		if !s.driver.Mute() {
			s.action = nil
			s.paused.Store(false)
			s.owner.Stats.Skipped()
			return nil
		}
	}
	if a.Hold.Never {
		s.paused.Store(true)
	}
	return nil
}

// ReplayFailed 将场景要求的重发失败纳入有效性检查。
func (s *Slot) ReplayFailed() { s.owner.Stats.Check("replay", false) }
