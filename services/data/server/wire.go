// Package server 装配 data 的写入和查询单元，供命令行及 allinone 复用。
package server

import (
	"context"
	"fmt"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

// wiring 是两个单元共用的装配上下文。写入所需的 TDengine 客户端只传入 writer 组件。
type wiring struct {
	rollout      rollout.Gate
	control      *pg.Control
	leases       *iamclient.GrantLeases
	rollups      rollup.Reader
	bucket       *oss.Bucket
	iam          *iamclient.Client
	evidence     pg.Evidence
	source       schema.Source
	access       grant.Service
	analytics    *analytics.Service
	am           *analyticsMetrics
	scheduler    schedulerv1.InternalServiceClient
	write        *writerUnit
	app          *app.App
	cfg          *conf.Config
	identity     string
	grpc         *grpcx.Server
	db, platform *db.DB
	mq           *mq.Conn
	publisher    *mq.Publisher
	writer       *outbox.Writer
	audit        *audit.Recorder
	prefixScan   *audit.Round
	cleanupScan  *audit.Round
	authorizer   *authz.Authorizer
	device       devicev1.InternalServiceClient
	reader       *tdx.Reader
	cache        *cache.Client
	products     *productclient.Cache
	schemas      *schema.Cache
	routes       *route.Cache
}

func (w *wiring) elector(ctx context.Context, key string) (*leader.Elector, error) {
	e, err := leader.New(ctx, w.mq.JetStream(), w.cfg.Leader, key, w.identity,
		leader.WithLogger(w.app.Logger()), leader.WithClock(w.app.Clock()),
		leader.WithMetrics(leader.NewMetrics(w.app.Metrics())))
	if err != nil {
		return nil, fmt.Errorf("data: 创建选举 %s: %w", key, err)
	}
	return e, nil
}
