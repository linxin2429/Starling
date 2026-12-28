package server

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/rollout"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/conf"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	store "github.com/linxin2429/Starling/services/notify/internal/data/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
	service "github.com/linxin2429/Starling/services/notify/internal/service/dispatch"
)

type delivery struct {
	Worker *store.Store
	Server *service.Server
	Queue  biz.Queue
}

func newDelivery(app, platform *db.DB, env *crypto.Envelope, clk clock.Clock, ids idgen.Generator,
	key []byte, hooks biz.Hooks, metrics *observe.Metrics, cfg conf.DeliveryConfig, gate rollout.Gate,
	instance string,
) (*delivery, error) {
	s, err := store.New(app, platform, env, clk, ids, key, hooks, metrics, cfg.Limits(), gate, instance)
	if err != nil {
		return nil, err
	}
	return &delivery{Worker: s, Server: service.NewServer(s), Queue: s}, nil
}

func (d *delivery) Purge(ctx context.Context, tenant string, before time.Time, limit int) (int, error) {
	return d.Worker.Purge(ctx, tenant, before, limit)
}
