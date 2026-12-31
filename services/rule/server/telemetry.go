package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/mq/telemetry/journal"
	"github.com/linxin2429/Starling/services/rule/conf"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
	ws "github.com/linxin2429/Starling/services/rule/internal/service/workflow"
)

// openTelemetry 核对遥测日志的流并打开读取入口。没有启用时不读取，但当前来源代登记过的话不能就绪：
// 本副本无法核对日志中的上报，相关窗口的结算都会被拒绝，须在发布时就停下。
func (w *wiring) openTelemetry(ctx context.Context, sources *wd.Sources) error {
	cfg := w.cfg.Telemetry
	if cfg.SourceEpoch != "" {
		epoch, err := idgen.Parse(cfg.SourceEpoch)
		if err != nil {
			return fmt.Errorf("rule: 解析来源代: %w", err)
		}
		sources.Epoch = epoch
		w.app.Add(&ws.LogRetirement{
			Retire: sources.RetireLog, Clock: w.app.Clock(), Logger: w.app.Logger(), Metrics: w.metrics,
		})
	}
	if !cfg.Enabled {
		w.app.Health().Register(health.Func("rule-telemetry", func(ctx context.Context) error {
			registered, err := sources.LogRegistered(ctx)
			if err != nil {
				return fmt.Errorf("rule: 核对遥测日志登记: %w", err)
			}
			if registered {
				return errors.New("rule: 遥测日志已登记，不能只关闭 telemetry.enabled。" +
					"没有更换来源代时，须先关闭写入开关、排空并更换来源代；已经更换时，把 telemetry.source_epoch 设为新的来源代")
			}
			return nil
		}))
		return nil
	}
	opts := mq.StreamOptions{}
	streams := mq.TelemetryStreams(sources.Partitions, opts, opts, opts, opts)
	if err := mq.VerifyStreams(ctx, w.nats.JetStream(), streams...); err != nil {
		return fmt.Errorf("rule: 校验遥测日志的流: %w", err)
	}
	records, err := telemetry.NewLog(w.nats, conf.Name, "", sources.Epoch, sources.Partitions)
	if err != nil {
		return fmt.Errorf("rule: 打开遥测日志: %w", err)
	}
	sources.Telemetry = &wd.TelemetryLog{
		Log: records, State: telemetry.NewState(w.nats, sources.Epoch),
		Journal: &journal.Journal{DB: w.db, Epoch: sources.Epoch},
	}
	return nil
}

// wireTelemetry 装配读者、死信重放消费者和维护任务。
func (w *wiring) wireTelemetry(sources *wd.Sources, ingress *ws.Ingress) error {
	t := sources.Telemetry
	if t == nil {
		return nil
	}
	a := w.app
	metrics := telemetry.NewMetrics(a.Metrics())
	divert := telemetry.NewDiverter(w.nats, t.Log, conf.Name)
	frames := ws.NewFrames(ws.FrameOptions{
		Ingress: ingress, Journal: sources, Dead: divert, Clock: a.Clock(), Metrics: w.metrics, Logger: a.Logger(),
		Full:    func() bool { return ingress.Intake.Full(telemetry.ReaderRule) },
		Healthy: w.sharedHealth,
	})
	owner, err := uuid.Parse(w.identity)
	if err != nil {
		return fmt.Errorf("rule: 副本标识: %w", err)
	}
	reader := telemetry.NewReader(t.Log, t.State, ws.ClaimJournal{Journal: t.Journal, Reset: frames.Reset},
		frames, nil, telemetry.ReaderOptions{
			Name: telemetry.ReaderRule, Owner: owner, Logger: a.Logger(), Metrics: metrics,
		})
	// 失败的记录留在读者内存中重试，重试流只用来重放死信。
	retrier := &telemetry.Retrier{
		Reader: telemetry.ReaderRule, Log: t.Log, Journal: t.Journal, Handler: frames, Divert: divert,
		Metrics: metrics, Logger: a.Logger(),
	}
	retries, err := mq.NewConsumer(w.nats, retrier.Spec())
	if err != nil {
		return fmt.Errorf("rule: 创建遥测重放消费者: %w", err)
	}
	records := &ws.FrameLog{
		Store: sources, Reader: reader, Partitions: sources.Partitions, Clock: a.Clock(), Logger: a.Logger(),
		Metrics: w.metrics,
	}
	a.Add(retries, records)
	a.Health().Register(health.Func(records.Name(), func(ctx context.Context) error {
		select {
		case <-retries.Ready():
			return records.Check(ctx)
		default:
			return errors.New("rule: 等待遥测重放消费者启动")
		}
	}))
	return nil
}

// sharedHealth 探测规则求值共用的数据库、缓存与消息连接。
func (w *wiring) sharedHealth(ctx context.Context) error {
	return errors.Join(w.db.Checker().Check(ctx), w.cache.Checker().Check(ctx), w.nats.Checker().Check(ctx))
}
