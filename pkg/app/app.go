// Package app 提供服务进程骨架：日志、追踪、指标、健康检查、管理端口、组件生命周期与优雅退出。
//
// 典型用法（在 services/<svc>/server 中装配）：
//
//	a, err := app.New(ctx, cfg.App)
//	if err != nil { return err }
//	defer func() {
//		if err != nil { _ = a.Close(ctx) }      // 装配失败：释放 New 创建的资源与已登记的清理
//	}()
//	db := ...                                   // 构造依赖（手动 DI）
//	a.OnStop("postgres", func(context.Context) error { db.Close(); return nil })
//	a.Add(grpcServer, natsConsumer)             // 注册长期运行的组件
//	return a.Run(ctx)                           // 阻塞直到退出
//
// 退出流程：收到 SIGINT/SIGTERM 或组件异常 → 就绪置 false → 等待 DrainDelay 摘流
// → 取消组件 context → 等待组件退出 → 逆序执行 OnStop 清理 → 关闭追踪与管理端口。
//
// 资源释放（清理函数、管理端口、追踪导出）只执行一次：Run 退出时执行；
// New 之后、Run 之前装配失败时由 Close 执行；Run 结束后再调用 Close 为无操作。
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/otelx"
)

// Component 是由 App 管理生命周期的长期运行单元（gRPC/HTTP 服务、消息消费者、定时任务等）。
//
// Run 必须阻塞运行，直到 ctx 被取消后完成收尾并返回 nil；
// 返回非 nil 错误表示组件异常，会触发整个进程优雅退出。
type Component interface {
	Name() string
	Run(ctx context.Context) error
}

type componentFunc struct {
	name string
	run  func(ctx context.Context) error
}

func (c componentFunc) Name() string                  { return c.name }
func (c componentFunc) Run(ctx context.Context) error { return c.run(ctx) }

// ComponentFunc 用函数构造组件。
func ComponentFunc(name string, run func(ctx context.Context) error) Component {
	return componentFunc{name: name, run: run}
}

type cleanup struct {
	name string
	fn   func(ctx context.Context) error
}

// App 是服务进程骨架。
type App struct {
	cfg        Config
	logger     *slog.Logger
	access     *slog.Logger
	levelVar   *slog.LevelVar
	health     *health.Registry
	metrics    *prometheus.Registry
	clock      clock.Clock
	signals    []os.Signal
	otelStop   otelx.ShutdownFunc
	components []Component
	cleanups   []cleanup
	admin      *adminServer

	releaseOnce sync.Once   // 保证资源只释放一次（Run 收尾与 Close 共用）
	released    atomic.Bool // 资源已释放（或正在释放），之后不能再 Run
}

// syncWriter 串行化多个日志器对同一输出的写入（每次 Write 为一条完整日志）。
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

// errClosed 表示 App 已经释放资源（Close 或 Run 已结束），不能再运行。
var errClosed = errors.New("app: 已关闭，不能再运行")

type settings struct {
	logWriter     io.Writer
	clock         clock.Clock
	signals       []os.Signal
	setDefaultLog bool
}

// Option 定制 App。
type Option func(*settings)

// WithLogWriter 指定日志输出位置（默认 stdout）。
func WithLogWriter(w io.Writer) Option { return func(s *settings) { s.logWriter = w } }

// WithClock 注入时钟（测试用）。
func WithClock(c clock.Clock) Option { return func(s *settings) { s.clock = c } }

// WithSignals 指定触发优雅退出的信号（默认 SIGINT、SIGTERM）。
func WithSignals(sig ...os.Signal) Option { return func(s *settings) { s.signals = sig } }

// WithoutDefaultLogger 不把日志器设置为 slog 默认日志器（测试中并行创建多个 App 时使用）。
func WithoutDefaultLogger() Option { return func(s *settings) { s.setDefaultLog = false } }

// New 创建 App：校验配置并初始化日志、追踪、指标与健康检查。
func New(ctx context.Context, cfg Config, opts ...Option) (*App, error) {
	s := settings{
		logWriter:     os.Stdout,
		clock:         clock.Real(),
		signals:       []os.Signal{os.Interrupt, syscall.SIGTERM},
		setDefaultLog: true,
	}
	for _, o := range opts {
		o(&s)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("app: 配置非法: %w", err)
	}
	info := buildinfo.Get()
	reg := metrics.NewRegistry(cfg.Name)
	logDropped := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace,
		Subsystem: "log",
		Name:      "sampling_dropped_total",
		Help:      "因日志采样（app.log.sampling）被丢弃的日志条数。",
	}, []string{"level"})
	reg.MustRegister(logDropped)
	// 进程日志器与访问日志器共用同一输出，由 syncWriter 串行化写入。
	out := &syncWriter{w: s.logWriter}
	fixed := log.WithAttrs(
		slog.String(log.KeyService, cfg.Name),
		slog.String(log.KeyVersion, info.Version),
		slog.String(log.KeyEnv, cfg.Env),
		slog.String(log.KeyInstance, cfg.InstanceID),
	)
	logger, levelVar, err := log.NewWithOptions(cfg.Log, out, fixed, log.WithClock(s.clock),
		log.WithDropHook(func(l slog.Level) { logDropped.WithLabelValues(l.String()).Inc() }),
	)
	if err != nil {
		return nil, fmt.Errorf("app: 初始化日志: %w", err)
	}
	accessCfg := cfg.Log
	accessCfg.Sampling.Enabled = false
	accessLogger, _, err := log.NewWithOptions(accessCfg, out, fixed, log.WithClock(s.clock))
	if err != nil {
		return nil, fmt.Errorf("app: 初始化访问日志: %w", err)
	}
	if s.setDefaultLog {
		// 进程级默认日志器：让使用 slog.Default 的第三方库输出到统一格式。
		slog.SetDefault(logger)
	}
	otelStop, err := otelx.Setup(ctx, cfg.Telemetry, otelx.Resource{
		Service: cfg.Name, Version: info.Version, Env: cfg.Env, Instance: cfg.InstanceID,
	})
	if err != nil {
		return nil, fmt.Errorf("app: 初始化追踪: %w", err)
	}
	a := &App{
		cfg:      cfg,
		logger:   logger,
		access:   accessLogger,
		levelVar: levelVar,
		health:   health.NewRegistry(2*time.Second, time.Second),
		metrics:  reg,
		clock:    s.clock,
		signals:  s.signals,
		otelStop: otelStop,
	}
	a.admin = newAdminServer(a)
	return a, nil
}

// Config 返回进程配置。
func (a *App) Config() Config { return a.cfg }

// Logger 返回进程日志器。
func (a *App) Logger() *slog.Logger { return a.logger }

// AccessLogger 返回访问日志器：与 Logger 输出位置、格式和固定字段相同，但不经采样（LOG-61 的采样会丢弃同一消息的
// 高频日志），供北向入口的完整访问日志使用（LOG-71）。级别取配置的初始级别，不随 LevelVar 的运行期调整变化。
func (a *App) AccessLogger() *slog.Logger { return a.access }

// LevelVar 返回可动态调整的日志级别。
func (a *App) LevelVar() *slog.LevelVar { return a.levelVar }

// Health 返回健康检查注册表，依赖组件应在此注册就绪检查。
func (a *App) Health() *health.Registry { return a.health }

// Metrics 返回进程级指标注册表。
func (a *App) Metrics() *prometheus.Registry { return a.metrics }

// Clock 返回进程时钟。
func (a *App) Clock() clock.Clock { return a.clock }

// AdminAddr 返回管理端口实际监听地址（Run 启动后有效，未启动时为空）。
func (a *App) AdminAddr() string { return a.admin.addr() }

// Add 注册长期运行的组件。必须在 Run 之前调用。
func (a *App) Add(c ...Component) { a.components = append(a.components, c...) }

// OnStop 注册退出时的清理函数（如关闭连接池），按注册的逆序执行。必须在 Run 之前调用。
func (a *App) OnStop(name string, fn func(ctx context.Context) error) {
	a.cleanups = append(a.cleanups, cleanup{name: name, fn: fn})
}

// Run 启动管理端口与全部组件，阻塞直到收到退出信号、ctx 被取消或某个组件异常，然后执行优雅退出。
// 返回第一个导致退出的组件错误；正常退出返回 nil。
// App 只能运行一次：Close 之后或 Run 结束后再次调用返回错误。
func (a *App) Run(ctx context.Context) error {
	if a.released.Load() {
		return errClosed
	}
	sigCtx, stopSignals := signal.NotifyContext(ctx, a.signals...)
	defer stopSignals()

	adminErr, err := a.admin.start(ctx)
	if err != nil {
		return a.finish(ctx, fmt.Errorf("app: 启动管理端口: %w", err))
	}

	// 组件 context 与信号解耦：收到信号后先摘流，再取消组件。
	runCtx, cancelRun := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRun()
	g, gctx := errgroup.WithContext(runCtx)
	for _, c := range a.components {
		g.Go(func() error {
			if err := c.Run(gctx); err != nil {
				return fmt.Errorf("组件 %s: %w", c.Name(), err)
			}
			return nil
		})
	}
	groupDone := make(chan error, 1)
	go func() { groupDone <- g.Wait() }()

	a.health.SetReady(true)
	a.logger.InfoContext(ctx, "服务已启动", "components", len(a.components), "admin", a.AdminAddr())

	var runErr error
	select {
	case <-sigCtx.Done():
		a.logger.InfoContext(ctx, "收到退出信号，开始优雅退出")
	case runErr = <-groupDone:
		groupDone = nil
		if runErr != nil {
			a.logger.ErrorContext(ctx, "组件异常退出，开始优雅退出", log.Err(runErr))
		}
	case err := <-adminErr:
		runErr = fmt.Errorf("app: 管理端口异常: %w", err)
		a.logger.ErrorContext(ctx, "管理端口异常退出，开始优雅退出", log.Err(err))
	}
	a.health.SetReady(false)
	if runErr == nil && groupDone != nil {
		if exited, err := a.drain(sigCtx, groupDone); exited {
			runErr, groupDone = err, nil
		}
	}
	cancelRun()
	return a.stop(ctx, groupDone, runErr)
}

// drain 等待 DrainDelay 供负载均衡摘流。期间若全部组件提前退出则停止等待，
// 并返回 exited=true 与组件的退出结果，调用方不得再从 groupDone 读取。
func (a *App) drain(ctx context.Context, groupDone <-chan error) (exited bool, err error) {
	if a.cfg.Shutdown.DrainDelay <= 0 {
		return false, nil
	}
	a.logger.InfoContext(ctx, "等待摘流", "delay", a.cfg.Shutdown.DrainDelay.String())
	t := a.clock.NewTimer(a.cfg.Shutdown.DrainDelay)
	defer t.Stop()
	select {
	case <-t.C():
		return false, nil
	case err := <-groupDone:
		return true, err
	}
}

// stop 等待组件退出、执行清理并返回最终错误。
func (a *App) stop(ctx context.Context, groupDone <-chan error, runErr error) error {
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.cfg.Shutdown.Timeout)
	defer cancel()
	if groupDone != nil {
		select {
		case err := <-groupDone:
			if runErr == nil {
				runErr = err
			}
		case <-shutdownCtx.Done():
			a.logger.ErrorContext(ctx, "组件在超时时间内未退出", "timeout", a.cfg.Shutdown.Timeout.String())
			if runErr == nil {
				runErr = errors.New("app: 组件退出超时")
			}
		}
	}
	return a.finish(shutdownCtx, runErr)
}

// finish 释放资源（逐项记录失败日志）并返回最终错误。
func (a *App) finish(ctx context.Context, runErr error) error {
	for _, f := range a.release(ctx) {
		if f.resource != "" {
			a.logger.ErrorContext(ctx, f.msg, "resource", f.resource, log.Err(f.err))
		} else {
			a.logger.ErrorContext(ctx, f.msg, log.Err(f.err))
		}
	}
	if runErr != nil {
		return runErr
	}
	a.logger.InfoContext(ctx, "服务已退出")
	return nil
}

// Close 释放 App 持有的资源：逆序执行 OnStop 登记的清理函数，再关闭管理端口与追踪导出。
//
// 用于 New 之后、Run 之前装配失败的路径（装配代码在返回错误前调用）；
// Close 是幂等的，Run 退出时已释放过资源，因此 Run 结束后调用为无操作。
// Close 不记录日志，以 errors.Join 返回全部释放失败，由调用方决定如何处理；Close 之后不能再调用 Run。
// Close 不能与 Run 并发调用——运行中的进程应通过取消 Run 的 ctx 退出。
func (a *App) Close(ctx context.Context) error {
	failures := a.release(ctx)
	errs := make([]error, 0, len(failures))
	for _, f := range failures {
		if f.resource != "" {
			errs = append(errs, fmt.Errorf("app: %s（%s）: %w", f.msg, f.resource, f.err))
		} else {
			errs = append(errs, fmt.Errorf("app: %s: %w", f.msg, f.err))
		}
	}
	return errors.Join(errs...)
}

// releaseFailure 是一项资源释放失败。
type releaseFailure struct {
	msg      string
	resource string // OnStop 登记的资源名，其他项为空
	err      error
}

// release 逆序执行清理函数并关闭管理端口与追踪导出，整个生命周期只执行一次；
// 第二次及以后调用直接返回 nil。
func (a *App) release(ctx context.Context) []releaseFailure {
	var failures []releaseFailure
	a.releaseOnce.Do(func() {
		a.released.Store(true)
		for i := len(a.cleanups) - 1; i >= 0; i-- {
			c := a.cleanups[i]
			if err := c.fn(ctx); err != nil {
				failures = append(failures, releaseFailure{"资源清理失败", c.name, err})
			}
		}
		if err := a.admin.shutdown(ctx); err != nil {
			failures = append(failures, releaseFailure{"关闭管理端口失败", "", err})
		}
		if err := a.otelStop(ctx); err != nil {
			failures = append(failures, releaseFailure{"关闭追踪导出失败", "", err})
		}
	})
	return failures
}
