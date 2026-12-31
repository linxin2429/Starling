package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/mq/telemetry/journal"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

const (
	trimInterval   = 2 * time.Second
	upkeepInterval = 15 * time.Second
	strayInterval  = time.Minute
	strayAge       = time.Hour
	markAge        = 24 * time.Hour
	strayPage      = 100
)

// logUnit 是 data-writer 的遥测日志部分：登记、两个读者、重试、裁剪与维护。
type logUnit struct {
	app         *app.App
	conn        *mq.Conn
	checkpoints *pg.Journal
	journal     *journal.Journal
	log         *telemetry.Log
	state       *telemetry.State
	metrics     *telemetry.Metrics
	signal      service.WriteSignal
	readers     []logReader

	registered atomic.Bool
}

type logReader struct {
	name   string
	reader *telemetry.Reader
	// missing 处理重试消息已丢失的未决。
	missing func(ctx context.Context, stray *telemetry.Stray) error
	retries *mq.Consumer
}

// openLogs 在启用时打开日志。登记过的来源代不允许只关闭配置，否则没有读者推进位置，窗口会一直等待。
func (w *wiring) openLogs(ctx context.Context, worker *checkpointLoop) error {
	logged, err := worker.journal.Logged(ctx)
	if err != nil {
		return fmt.Errorf("data: 核对遥测日志登记: %w", err)
	}
	if !w.cfg.Telemetry.Enabled {
		if logged {
			return errors.New("data: 遥测日志已登记，不能只关闭 telemetry.enabled，须先关闭开关、排空并更换来源代")
		}
		return nil
	}
	epoch := worker.journal.Epoch
	records, err := telemetry.NewLog(w.mq, conf.Name, "", epoch, w.cfg.NATS.Partitions)
	if err != nil {
		return fmt.Errorf("data: 打开遥测日志: %w", err)
	}
	u := &logUnit{
		app: w.app, conn: w.mq, checkpoints: worker.journal,
		journal: &journal.Journal{DB: w.db, Epoch: epoch}, log: records,
		state: worker.inspector.State, metrics: telemetry.NewMetrics(w.app.Metrics()),
	}
	u.registered.Store(logged)
	w.write.logs, worker.logs = u, u
	return w.addTrimmer(ctx, u, worker.inspector.Maintainer)
}

// register 由持有检查点租约的副本执行。名单由 iotctl 在全部服务升级后写入，在此之前不登记。
// 登记之前日志必须为空：窗口按空日志处理登记前的截点，已有内容时会漏算。
func (u *logUnit) register(ctx context.Context, lease int64) error {
	if u.registered.Load() {
		return nil
	}
	logged, err := u.checkpoints.Logged(ctx)
	if err != nil || logged {
		return err
	}
	if listed, err := u.listed(ctx); err != nil || !listed {
		return err
	}
	logs, err := u.empty(ctx)
	if err != nil {
		return err
	}
	if err := u.checkpoints.RegisterLogs(ctx, lease, logs); err != nil {
		return fmt.Errorf("data: 登记遥测日志: %w", err)
	}
	u.app.Logger().InfoContext(ctx, "已登记遥测日志", slog.Int("partitions", len(logs)))
	return nil
}

// listed 判断名单是否已包含本服务的两个读者。
func (u *logUnit) listed(ctx context.Context) (bool, error) {
	names, err := u.state.Readers(ctx)
	if errors.Is(err, telemetry.ErrUnregistered) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("data: 读取遥测日志名单: %w", err)
	}
	return slices.Contains(names, telemetry.ReaderTimeseries) && slices.Contains(names, telemetry.ReaderLatest), nil
}

// empty 核对全部日志都为空，返回它们的创建时间。
func (u *logUnit) empty(ctx context.Context) ([]pg.LogStreams, error) {
	logs := make([]pg.LogStreams, u.log.Partitions())
	group, call := errgroup.WithContext(ctx)
	group.SetLimit(16)
	for p := range logs {
		group.Go(func() error {
			raw, err := u.log.Bounds(call, mq.StreamTelemetryRaw, p)
			if err != nil {
				return err
			}
			standard, err := u.log.Bounds(call, mq.StreamTelemetry, p)
			if err != nil {
				return err
			}
			if raw.Last != 0 || standard.Last != 0 {
				return fmt.Errorf("data: 遥测日志分区 %d 在登记前已有内容，须更换来源代", p)
			}
			logs[p] = pg.LogStreams{Raw: raw.Created, Standard: standard.Created}
			return nil
		})
	}
	return logs, group.Wait()
}

func (w *wiring) addTrimmer(ctx context.Context, u *logUnit, maintainer *mq.Conn) error {
	records, err := telemetry.NewLog(maintainer, conf.Name, "", u.log.Epoch(), u.log.Partitions())
	if err != nil {
		return fmt.Errorf("data: 打开遥测日志维护连接: %w", err)
	}
	trimmer := telemetry.NewTrimmer(records, telemetry.NewState(maintainer, u.log.Epoch()), u.metrics)
	const key = "telemetry-trim.data"
	e, err := w.elector(ctx, key)
	if err != nil {
		return err
	}
	w.app.Add(app.ComponentFunc(key, func(ctx context.Context) error {
		return e.Run(ctx, func(lease context.Context) error {
			u.every(lease, trimInterval, func(ctx context.Context) error {
				if !u.registered.Load() {
					return nil
				}
				return trimmer.RunOnce(ctx)
			}, "裁剪遥测日志失败")
			return nil
		})
	}))
	return nil
}

// every 定期执行一项维护，失败时按 10 秒限频记录，下一次重试。
func (u *logUnit) every(ctx context.Context, interval time.Duration, run func(context.Context) error, failure string) {
	clk := u.app.Clock()
	tick := clk.NewTicker(interval)
	defer tick.Stop()
	var reported time.Time
	for {
		call, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := run(call)
		cancel()
		if err != nil && ctx.Err() == nil && clk.Since(reported) >= 10*time.Second {
			u.app.Logger().WarnContext(ctx, failure, slog.Any("error", err))
			reported = clk.Now()
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C():
		}
	}
}

// addLogs 装配两个读者。每个副本都运行读者，由位置表分配分区。
func (w *wiring) addLogs() error {
	u := w.write
	l := u.logs
	if l == nil {
		return nil
	}
	divert := telemetry.NewDiverter(w.mq, l.log, conf.Name)
	store := &service.StoreFrames{
		Consumers: u.handlers, Writer: w.recordWriter(service.WriterTD, &u.device, nil),
		Paused:  func() bool { return u.device.Paused() || u.td.IsOpen() },
		Journal: l.journal, Repaired: w.evidence.Repaired, Signal: &l.signal,
	}
	latest := service.LatestFrames{Consumers: u.handlers, Journal: l.journal}
	for _, item := range []struct {
		name    string
		handler interface {
			telemetry.Handler
			telemetry.RetryHandler
			telemetry.Abandoner
			Missing(ctx context.Context, stray *telemetry.Stray) error
		}
		keep bool
	}{{telemetry.ReaderTimeseries, store, false}, {telemetry.ReaderLatest, latest, true}} {
		retrier := &telemetry.Retrier{
			Reader: item.name, Log: l.log, Journal: l.journal, Handler: item.handler, Divert: divert,
			Abandoner: item.handler, Metrics: l.metrics, Logger: w.app.Logger(),
		}
		retries, err := mq.NewConsumer(w.mq, retrier.Spec())
		if err != nil {
			return fmt.Errorf("data: 创建遥测重试消费者 %s: %w", item.name, err)
		}
		w.app.Add(retries)
		l.readers = append(l.readers, logReader{
			name: item.name, missing: item.handler.Missing, retries: retries,
			reader: telemetry.NewReader(l.log, l.state, l.journal, item.handler,
				&telemetry.Diversion{Diverter: divert, Abandoner: item.handler}, telemetry.ReaderOptions{
					Name: item.name, Owner: idgen.New(), KeepWithoutJournal: item.keep,
					Logger: w.app.Logger(), Metrics: l.metrics,
				}),
		})
	}
	w.app.Add(app.ComponentFunc("telemetry-log", l.run))
	w.app.Health().Register(health.Func("telemetry-log", l.check))
	return nil
}

// check 在登记之后要求两个读者都完成首次认领。登记之前只等待，不影响现有链路，也不阻止滚动升级。
func (u *logUnit) check(context.Context) error {
	for i := range u.readers {
		r := &u.readers[i]
		select {
		case <-r.retries.Ready():
		default:
			return fmt.Errorf("等待遥测重试消费者 %s 启动", r.name)
		}
		if !u.registered.Load() {
			continue
		}
		select {
		case <-r.reader.Ready():
		default:
			return fmt.Errorf("遥测日志已登记，读者 %s 尚未就绪", r.name)
		}
	}
	return nil
}

func (u *logUnit) run(ctx context.Context) error {
	if !u.await(ctx) {
		return nil
	}
	group, inner := errgroup.WithContext(ctx)
	for i := range u.readers {
		r := &u.readers[i]
		group.Go(func() error { return r.reader.Run(inner) })
	}
	group.Go(func() error {
		var inspected time.Time
		u.every(inner, upkeepInterval, func(ctx context.Context) error { return u.upkeep(ctx, &inspected) },
			"维护遥测日志未决失败")
		return nil
	})
	return group.Wait()
}

// await 等待任一副本完成登记。
func (u *logUnit) await(ctx context.Context) bool {
	waiting, cancel := context.WithCancel(ctx)
	defer cancel()
	u.every(waiting, time.Second, func(ctx context.Context) error {
		logged, err := u.checkpoints.Logged(ctx)
		if logged {
			u.registered.Store(true)
			cancel()
		}
		return err
	}, "查询遥测日志登记失败")
	return u.registered.Load() && ctx.Err() == nil
}

func (u *logUnit) upkeep(ctx context.Context, inspected *time.Time) error {
	now := u.app.Clock().Now()
	inspect := now.Sub(*inspected) >= strayInterval
	if inspect {
		*inspected = now
	}
	var failed []error
	for i := range u.readers {
		r := &u.readers[i]
		if inspect {
			failed = append(failed, u.closeStrays(ctx, r),
				u.journal.Sweep(ctx, r.name, markAge), u.journal.Forget(ctx, r.name))
		}
		count, oldest, err := u.journal.Opened(ctx, r.name)
		if err != nil {
			failed = append(failed, err)
			continue
		}
		u.metrics.Open(r.name, count, oldest, now)
	}
	return errors.Join(failed...)
}

// closeStrays 为重试消息已经丢失的未决登记缺口并关闭。
func (u *logUnit) closeStrays(ctx context.Context, r *logReader) error {
	strays, err := lostStrays(func() ([]telemetry.Stray, error) {
		return u.journal.Strays(ctx, r.name, strayAge, strayPage)
	}, func(s *telemetry.Stray) (bool, error) { return u.retained(ctx, r.name, s) })
	if err != nil {
		return err
	}
	for i := range strays {
		s := &strays[i]
		if err := r.missing(ctx, s); err != nil {
			return err
		}
		u.app.Logger().ErrorContext(ctx, "遥测重试消息丢失，已登记缺口并关闭未决", slog.String("reader", r.name),
			slog.Int("partition", s.Partition), slog.Uint64("frame", s.Record.Frame))
	}
	return nil
}

// retained 判断重试流中是否还有这条未决的消息。
func (u *logUnit) retained(ctx context.Context, reader string, s *telemetry.Stray) (bool, error) {
	stream, err := u.conn.JetStream().Stream(ctx, mq.StreamTelemetryRetry)
	if err != nil {
		return false, fmt.Errorf("读取重试流: %w", err)
	}
	m, err := stream.GetMsg(ctx, s.RetrySeq)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("核对重试消息: %w", err)
	}
	return m.Subject == mq.TelemetryRetrySubject(reader, s.Partition), nil
}

// lostStrays 找出重试消息已经丢失的未决。重试成功时先关闭未决再确认消息，
// 因此查不到消息之后还要再查一次未决，仍然打开才是真的丢失。
func lostStrays(open func() ([]telemetry.Stray, error), retained func(*telemetry.Stray) (bool, error),
) ([]telemetry.Stray, error) {
	strays, err := open()
	if err != nil {
		return nil, err
	}
	missing := make(map[telemetry.Record]bool)
	for i := range strays {
		ok, err := retained(&strays[i])
		if err != nil {
			return nil, err
		}
		if !ok {
			missing[strays[i].Record] = true
		}
	}
	if len(missing) == 0 {
		return nil, nil
	}
	strays, err = open()
	return slices.DeleteFunc(strays, func(s telemetry.Stray) bool { return !missing[s.Record] }), err
}

// ConsumerAckFloor 返回时序写入者在一个来源上可以证明完成的位置，供最新值冷回填等待。
// 触发事件来自标准化日志时取读者位置，未决以内的历史还没有写入。
func (w *wiring) ConsumerAckFloor(ctx context.Context, stream, durable string) (uint64, error) {
	kind, p, ok := mq.ParseTelemetryStream(stream)
	if !ok || kind != mq.StreamTelemetry || w.write.logs == nil {
		return w.mq.ConsumerAckFloor(ctx, stream, durable)
	}
	return w.write.logs.journal.Settled(ctx, durable, p)
}
