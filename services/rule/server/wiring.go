// Package server 将可对外提供 gRPC 的执行进程与按组隔离的外发进程分别装配。
package server

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/rollout"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/rule/conf"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/data"
	"github.com/linxin2429/Starling/services/rule/internal/data/tenantlist"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
	"github.com/linxin2429/Starling/services/rule/internal/service"
)

type targets interface {
	Lookup(ctx context.Context, tenantID, targetID string, revision int64) (ruleengine.Target, error)
}

type wiring struct {
	access       *data.Access
	gate         rollout.Gate
	app          *app.App
	cfg          *conf.Config
	grpc         *grpcx.Server
	messages     *errorx.Catalog
	db, platform *db.DB
	env          *crypto.Envelope
	cache        *cache.Client
	nats         *mq.Conn
	publisher    *mq.Publisher
	outbox       *outbox.Writer
	auth         *authz.Authorizer
	pager        *pagination.Pager
	iam          *iamclient.Client
	device       *deviceclient.Client
	devices      devicev1.InternalServiceClient
	product      *productclient.Client
	scheduler    schedulerv1.InternalServiceClient
	alarm        alarmv1.InternalServiceClient
	command      commandv1.InternalServiceClient
	notify       notifyv1.InternalServiceClient
	dataAPI      datav1.InternalServiceClient
	script       *scriptclient.Client
	latest       *latest.Reader
	rule         rulev1.InternalServiceClient // 仅 sink
	catalog      *catalog.Catalog             // internal/biz/catalog
	workflow     *workflow.Engine
	authorizer   service.SinkAuthorizer

	identity                         string
	metrics                          *observe.Metrics
	leases                           *iamclient.GrantLeases
	quotas                           *iamclient.QuotaCache
	products                         *productclient.Cache
	tasks                            *lro.Store
	recomputeTerminal                lro.OnTerminal
	store                            *data.Store
	tenantSources                    *tenantlist.Sources
	sinkTargets, subscriptionTargets targets
}

func (w *wiring) internal(tenant string) bool {
	id, err := uuid.Parse(tenant)
	return err == nil && id.String() == tenant && w.gate.Internal(id)
}

func (w *wiring) external(tenant string) bool {
	id, err := uuid.Parse(tenant)
	return err == nil && id.String() == tenant && w.gate.External(id)
}
