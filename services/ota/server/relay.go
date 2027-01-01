package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	otav1 "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/ota/conf"
)

const election = "outbox." + conf.Name

func newRelay(ctx context.Context, a *app.App, cfg *conf.Config, pool *db.DB, conn *mq.Conn) (*outbox.Relay, error) {
	instance := cfg.App.InstanceID + "-" + idgen.New().String()
	e, err := leader.New(ctx, conn.JetStream(), cfg.Leader, election, instance,
		leader.WithLogger(a.Logger()), leader.WithClock(a.Clock()), leader.WithMetrics(leader.NewMetrics(a.Metrics())))
	if err != nil {
		return nil, fmt.Errorf("ota: 初始化选主: %w", err)
	}
	writer := outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: a.Clock(), IDs: idgen.V7{}})
	rec, err := audit.NewRecorder(conf.Name, writer, audit.WithClock(a.Clock()))
	if err != nil {
		return nil, err
	}
	lease := &auditedLease{Elector: e, instance: instance, pool: pool, recorder: rec}
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: conf.Name})
	return outbox.NewRelay(pool.Gorm(), pub, lease, conf.Name, cfg.Outbox,
		outbox.WithClock(a.Clock()), outbox.WithLogger(a.Logger()), outbox.WithMetrics(conn.Metrics()))
}

type auditedLease struct {
	*leader.Elector
	instance string
	pool     *db.DB
	recorder *audit.Recorder
}

// Run 由应用账号写入租约审计。结束时的记录允许由继任者发布。
func (l *auditedLease) Run(ctx context.Context, work func(context.Context) error) error {
	return l.Elector.Run(ctx, func(ctx context.Context) error {
		if _, err := l.FencingToken(ctx); err != nil {
			return err
		}
		if err := l.record(ctx, "started"); err != nil {
			return err
		}
		err := work(ctx)
		end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		return errors.Join(err, l.record(end, "finished"))
	})
}

func (l *auditedLease) record(ctx context.Context, action string) error {
	return l.pool.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		return l.recorder.Record(ctx, l.pool.Conn(ctx), audit.Entry{
			TenantID: audit.PlatformTenantID, Entity: "platform_task", Action: action,
			Actor:        new(audit.SystemActor(conf.Name)),
			ResourceType: "ota.iot/PlatformTask", ResourceName: "platformTasks/" + election,
			New: &otav1.PlatformTaskAuditSummary{Task: election, Instance: l.instance},
		})
	})
}
