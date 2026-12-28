package server

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/data/adapter"
	"github.com/linxin2429/Starling/services/notify/internal/service/dispatch"
)

// runEgress 不建立业务监听，不初始化任何数据库、KMS、消息系统或身份管理客户端。
func runEgress(ctx context.Context, cfg *conf.Config) error {
	if cfg == nil || cfg.Units != "egress" {
		return errors.New("notify: 必须使用隔离出口角色")
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	a, err := app.New(ctx, cfg.App)
	if err != nil {
		return err
	}
	if err := registerEgress(a, cfg); err != nil {
		return errors.Join(err, a.Close(context.WithoutCancel(ctx)))
	}
	return a.Run(ctx)
}

func registerEgress(a *app.App, cfg *conf.Config) error {
	if err := cfg.Egress.Validate(); err != nil {
		return err
	}
	gate, err := cfg.Rollout.Compile(cfg.App.Env)
	if err != nil {
		return err
	}
	tokens, err := serviceSigner(cfg, "notify-egress", a.Clock())
	if err != nil {
		return fmt.Errorf("notify: 隔离进程签发器: %w", err)
	}
	client := cfg.Notify
	client.MaxAttempts = 1
	conn, err := grpcx.Dial(client, tokens, grpc.WithDisableRetry())
	if err != nil {
		return fmt.Errorf("notify: 派发控制通路: %w", err)
	}
	a.OnStop("notify-api", func(context.Context) error { return conn.Close() })
	metrics, err := egress.NewMetrics(a.Metrics())
	if err != nil {
		return fmt.Errorf("notify: 出口指标: %w", err)
	}
	sender, err := adapter.New(cfg.Egress, a.Clock(), metrics, gate)
	if err != nil {
		return err
	}
	a.OnStop("notify-egress", func(context.Context) error { sender.Close(); return nil })
	w, err := dispatch.NewWorker(cfg.Egress, v1.NewInternalServiceClient(conn), sender, a.Clock(), gate)
	if err != nil {
		return err
	}
	a.Health().Register(w)
	a.Add(w)
	return nil
}
