package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"sort"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// ExportsBucket 是导入导出使用的 bucket（ADR-0013；生命周期 7 天与未完成分片上传 1 天后中止，第 8.5 节）。
const ExportsBucket = "iot-exports"

// infra 是 device 依赖的基础设施连接与密钥集（创建后立即登记到 app 的生命周期，LAY-32）。
type infra struct {
	// 请求池与业务池隔离，会话仅经只读接口访问。
	dbRequest *db.DB
	cache     *cache.Client
	sessions  *session.Reader
	// 业务池（消费者、北向点查询与写操作）、查询池（范围查询，语句超时 3s）、
	// 内部池（内部点查询）、DEKStore 专用池（绝不加入业务事务）、平台池（device_platform，只供任务清理的只读列出）。
	db, dbQuery, dbInternal, dbDEK, dbPlatform *db.DB
	nats                                       *mq.Conn
	kms                                        crypto.KMS
	// objects 为 iot-exports 的 bucket 句柄（device 独立的 S3 身份）。
	objects *oss.Bucket
	metrics *data.Metrics
	// verifierKeys 与 keyPolicies 为内部主体令牌的验签公钥与 kid 策略（ADR-0027）。
	verifierKeys *authn.KeySet
	keyPolicies  map[string]authn.KeyPolicy
	// serviceKeys 为 device 自身的服务身份签名密钥集。
	serviceKeys *authn.KeySet
	// iam 为 iam 内部接口客户端（以 device 服务身份调用，受众 iot-internal-iam）；expander 为带缓存的部门展开器。
	iam      *iamclient.Client
	expander *iamclient.OrgExpander
	// product 为 product 内部接口客户端（受众 iot-internal）；products 为产品配置缓存（app.Component，由 components 运行）。
	product  *productclient.Client
	products *productclient.Cache
	// identity 为本实例标识（leader 选举）。
	identity string
}

// openInfra 按配置建立连接；每个资源创建成功后立即登记清理，装配失败时由调用方 a.Close 释放。
func openInfra(ctx context.Context, a *app.App, cfg *conf.Config) (*infra, error) {
	in := &infra{}
	var err error
	if in.metrics, err = data.NewMetrics(a.Metrics()); err != nil {
		return nil, err
	}
	if err := in.openPools(ctx, a, cfg); err != nil {
		return nil, err
	}
	if in.nats, err = mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock())); err != nil {
		return nil, fmt.Errorf("device: 连接 NATS: %w", err)
	}
	a.OnStop("nats", in.nats.Close)
	a.Health().Register(in.nats.Checker())
	in.cache, err = cache.Open(cfg.Cache, cache.WithName(conf.Name),
		cache.WithRegisterer(a.Metrics()), cache.WithContextTimeout())
	if err != nil {
		return nil, fmt.Errorf("device: 创建 Valkey 客户端: %w", err)
	}
	a.OnStop("valkey", func(context.Context) error { return in.cache.Close() })
	data.ProtectRequestWrites(in.cache)
	in.sessions = session.NewReaderWithClock(in.cache, a.Clock())
	if in.kms, err = crypto.NewKMS(cfg.KMS, nil); err != nil {
		return nil, fmt.Errorf("device: 创建 KMS: %w", err)
	}
	// 对象存储不加入就绪检查：S3 不可用只影响导入导出（第 13 节），不应摘掉整个服务的流量
	client, err := oss.Open(cfg.OSS, oss.Deps{Registerer: a.Metrics(), Clock: a.Clock()})
	if err != nil {
		return nil, fmt.Errorf("device: 创建对象存储客户端: %w", err)
	}
	if in.objects, err = client.Bucket(ExportsBucket); err != nil {
		return nil, fmt.Errorf("device: %w", err)
	}
	if err := in.openClients(a, cfg); err != nil {
		return nil, err
	}
	in.identity = instanceID()
	return in, nil
}

// openPools 建立连接池（各自注册 iot_db_pool_*{pool=…}）；只有业务池加入就绪检查（其余池与它同库）。
func (in *infra) openPools(ctx context.Context, a *app.App, cfg *conf.Config) error {
	pools := []struct {
		name string
		cfg  db.Config
		dst  **db.DB
	}{
		{"postgres", cfg.DB, &in.db},
		{"postgres-query", cfg.QueryPoolConfig(), &in.dbQuery},
		{"postgres-internal", cfg.InternalPoolConfig(), &in.dbInternal},
		{"postgres-request", cfg.RequestPoolConfig(), &in.dbRequest},
		{"postgres-dek", cfg.DEKPoolConfig(), &in.dbDEK},
		{"postgres-platform", cfg.DBPlatform, &in.dbPlatform},
	}
	for i := range pools {
		p := &pools[i]
		pool, err := db.Open(ctx, p.cfg, db.WithName(p.name), db.WithRegisterer(a.Metrics()), db.WithClock(a.Clock()))
		if err != nil {
			return fmt.Errorf("device: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		*p.dst = pool
	}
	a.Health().Register(in.db.Checker())
	return nil
}

// openClients 创建服务身份密钥集、iam 与 product 的内部接口客户端：同一组密钥建两个令牌源，调用 iam 用受众
// iot-internal-iam，调用 product 用受众 iot-internal（设计第 11 节）；出站前清除上游主体令牌。
func (in *infra) openClients(a *app.App, cfg *conf.Config) error {
	var err error
	if in.verifierKeys, in.keyPolicies, err = authn.NewVerifierKeys(cfg.PrincipalToken.Keys); err != nil {
		return fmt.Errorf("device: principal_token.keys: %w", err)
	}
	if in.serviceKeys, err = serviceKeySet(cfg.ServiceToken); err != nil {
		return err
	}
	iamTokens, err := iamclient.NewTokenSource(in.serviceKeys, cfg.PrincipalToken.PrincipalTokenConfig, conf.Name,
		a.Clock(), idgen.V7{})
	if err != nil {
		return fmt.Errorf("device: %w", err)
	}
	if in.iam, err = iamclient.Dial(cfg.IAM, iamTokens); err != nil {
		return fmt.Errorf("device: 连接 iam: %w", err)
	}
	a.OnStop("iam", in.iam.Close)
	in.expander = iamclient.NewOrgExpander(in.iam, iamclient.WithExpanderClock(a.Clock()))

	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, in.serviceKeys, a.Clock(),
		idgen.V7{})
	if err != nil {
		return fmt.Errorf("device: 创建服务令牌签发器: %w", err)
	}
	productTokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return fmt.Errorf("device: 创建 product 服务令牌源: %w", err)
	}
	if in.product, err = productclient.Dial(cfg.Product, productTokens); err != nil {
		return fmt.Errorf("device: 连接 product: %w", err)
	}
	a.OnStop("product", in.product.Close)
	in.products, err = productclient.NewCache(in.product, cfg.ProductCacheOptions(a.Clock(), a.Metrics()))
	if err != nil {
		return fmt.Errorf("device: 创建产品配置缓存: %w", err)
	}
	return nil
}

// serviceKeySet 把 service_token 配置（kid → 私钥）转换为签名密钥集（只有 active 用于签名）。
func serviceKeySet(cfg conf.ServiceTokenConfig) (*authn.KeySet, error) {
	kids := make([]string, 0, len(cfg.Keys))
	for kid := range cfg.Keys {
		kids = append(kids, kid)
	}
	sort.Strings(kids)
	ks := authn.KeySetConfig{Active: cfg.Active}
	for _, kid := range kids {
		ks.Keys = append(ks.Keys, authn.KeyConfig{ID: kid, PrivateKey: cfg.Keys[kid].PrivateKey})
	}
	set, err := authn.NewKeySetFromConfig(ks)
	if err != nil {
		return nil, fmt.Errorf("device: service_token 密钥集: %w", err)
	}
	return set, nil
}

// elector 创建选举参与者（key 如 outbox.device、task-cleanup.device）；共用 app 注册表中的选主指标（iot_leader_*）。
func (in *infra) elector(ctx context.Context, a *app.App, cfg leader.Config, key string) (*leader.Elector, error) {
	e, err := leader.New(ctx, in.nats.JetStream(), cfg, key, in.identity,
		leader.WithLogger(a.Logger()), leader.WithClock(a.Clock()), leader.WithMetrics(leader.NewMetrics(a.Metrics())))
	if err != nil {
		return nil, fmt.Errorf("device: 创建选举 %s: %w", key, err)
	}
	return e, nil
}

// instanceID 返回实例标识：主机名（K8s 中为 Pod 名）加随机后缀，避免同名进程互相顶替。
func instanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = conf.Name
	}
	b := make([]byte, 4)
	_, _ = rand.Read(b) // crypto/rand.Read 不会失败
	return host + "-" + hex.EncodeToString(b)
}
