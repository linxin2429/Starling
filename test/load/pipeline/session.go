package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Session 在专项验收期间维持一份已预置的模拟器负载，时间取自实际运行记录。
// 调用方必须在所有退出路径调用 Close。
type Session struct {
	Fixture
	RunID, RunDir          string
	SteadyStart, SteadyEnd time.Time

	cancel context.CancelFunc
	done   chan struct{}
	err    error
	plan   *layout
}

// Wait 等待模拟器完成、生成合并报告并回收临时监控配置。业务专项的验收由调用方进行。
func (s *Session) Wait() error {
	<-s.done
	return s.err
}

// Close 提前取消负载并等待模拟器和运行资源完全退出。自然结束后重复关闭也安全。
func (s *Session) Close() error {
	s.cancel()
	return s.Wait()
}

// StartSession 运行共享的双租户基线。专项可在稳态时间窗口内发送自己的查询或指令。
// steady 为零时使用场景文件的稳态时长。allow 列出专项的注入必然使其不满足的模拟器检查项，其余检查项仍须满足。
func StartSession(ctx context.Context, name string, steady time.Duration, allow ...string) (*Session, error) {
	if name != baseline && name != singleBaseline && name != smallBaseline {
		return nil, errors.New("专项只能复用 10 万或 1 万连接基线")
	}
	l, err := localLayout(name, "")
	if err != nil {
		return nil, err
	}
	if err := l.setSteady(steady); err != nil {
		return nil, err
	}
	job, err := prepareJob(ctx, l)
	if err != nil {
		return nil, err
	}
	job.sim.allow = allow
	return job.startSession(ctx)
}

type job struct {
	l *layout
	prepared
	monitor    monitor
	containers containers
	clk        clock.Clock
	bus        bus
	r          *record
}

func (j *job) startSession(ctx context.Context) (*Session, error) {
	l := j.l
	res := &Session{Fixture: j.public(), RunID: l.runID, RunDir: l.runDir, done: make(chan struct{}), plan: l}
	begun := make(chan struct{})
	run, cancel := context.WithCancel(ctx)
	res.cancel = cancel
	go func() {
		defer cancel()
		defer close(res.done)
		defer j.close()
		res.err = j.live(run, func(_ context.Context, t timeline) error {
			p, err := t.phase("steady")
			if err != nil {
				return err
			}
			res.SteadyStart, res.SteadyEnd = time.UnixMilli(p.Start), time.UnixMilli(p.End)
			close(begun)
			return nil
		})
		if res.err == nil {
			res.err = j.sim.report(run)
		}
	}()
	select {
	case <-begun:
		return res, nil
	case <-res.done:
		if res.err == nil {
			return res, nil
		}
		return nil, res.err
	case <-ctx.Done():
		return nil, errors.Join(ctx.Err(), res.Close())
	}
}

func prepareJob(ctx context.Context, l *layout) (*job, error) {
	clk := clock.Real()
	if err := l.prepareScenario(); err != nil {
		return nil, err
	}
	if err := l.limits(clk.Now()); err != nil {
		return nil, err
	}
	m, err := localMonitor(clk)
	if err != nil {
		return nil, err
	}
	j := &job{l: l, clk: clk, monitor: m, containers: containers{l, clk, docker}, r: l.record()}
	if l.Name != smoke {
		j.bus, err = openBus()
		if err != nil {
			return nil, err
		}
		if err := j.bus.preflight(ctx, l.Name); err != nil {
			j.close()
			return nil, err
		}
	}
	j.prepared, err = l.prepare(ctx, os.Stdout)
	if err != nil {
		j.close()
		return nil, err
	}
	return j, nil
}

func (j *job) close() {
	if j.bus.conn != nil {
		j.bus.conn.Close()
	}
	j.monitor.client.CloseIdleConnections()
	if j.g != nil {
		j.g.client.CloseIdleConnections()
	}
}

func (j *job) live(ctx context.Context, inspect func(context.Context, timeline) error) (err error) {
	l := j.l
	loops := 0
	if l.needsCalibration() {
		loops, err = j.calibrate(ctx)
		if err != nil {
			return err
		}
		j.r.observe("script_loops_per_ms", float64(loops))
	}
	if l.Name != smoke {
		if err := j.bus.preflight(ctx, l.Name); err != nil {
			return err
		}
		if err := j.bus.checkDLQ(ctx, dlqFilter(l.Name, l.fault)); err != nil {
			return invalid("运行前死信状态不满足要求: %v", err)
		}
		ids, silenceErr := j.monitor.silence(ctx, l.runID)
		defer func() {
			err = errors.Join(err, cleanup(ctx, func(ctx context.Context) error {
				return j.monitor.unsilence(ctx, ids)
			}))
		}()
		if silenceErr != nil {
			return silenceErr
		}
	}
	path, err := l.discovery()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.Remove(path)) }()
	if l.devices() >= 100000 {
		defer func() {
			err = errors.Join(err, privateWrite(filepath.Join(l.work, "last-large-run"), []byte(l.runID)))
		}()
	}
	return j.sim.concurrent(ctx, j.clk, loops, inspect)
}

func (s simulator) concurrent(ctx context.Context, clk clock.Clock, loops int,
	inspect func(context.Context, timeline) error,
) error {
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return s.start(ctx, loops) })
	group.Go(func() error {
		t, err := s.schedule(ctx, clk)
		if err != nil {
			return err
		}
		return inspect(ctx, t)
	})
	return group.Wait()
}

// ValidateBaseline 等负载完成后核对每分钟实际消息数、模拟器有效性、三副本和死信。
// 专项复用同一轮负载时调用此方法，额外的业务断言仍由各专项给出。
func (s *Session) ValidateBaseline(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
	}
	if s.err != nil {
		return s.err
	}
	var r report
	if err := readJSON(filepath.Join(s.RunDir, "report.json"), &r); err != nil {
		return err
	}
	if err := r.check(s.plan, nil); err != nil {
		return err
	}
	b, err := openBus()
	if err != nil {
		return err
	}
	defer b.conn.Close()
	return errors.Join(b.preflight(ctx, s.plan.Name), b.checkDLQ(ctx, "dlq.>"))
}
