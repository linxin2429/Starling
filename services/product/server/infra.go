package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"sort"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/product/conf"
	"github.com/linxin2429/Starling/services/product/internal/data"
)

// dekPoolMaxConns 是 DEKStore 专用连接池的上限（DEK 按租户缓存，读写很少）。
const dekPoolMaxConns = 4

// infra 是 product 依赖的基础设施连接与密钥集（创建后立即登记到 app 的生命周期，LAY-32）。
type infra struct {
	db      *db.DB // 运行时连接（product_app）
	dbDEK   *db.DB // DEKStore 专用连接池（同一账号，绝不加入业务事务）
	nats    *mq.Conn
	kms     crypto.KMS
	metrics *data.Metrics
	// verifierKeys 与 keyPolicies 为内部主体令牌的验签公钥与 kid 策略（ADR-0027）。
	verifierKeys *authn.KeySet
	keyPolicies  map[string]authn.KeyPolicy
	// serviceKeys 为 product 自身的服务身份签名密钥集。
	serviceKeys *authn.KeySet
	// iam 为 iam 内部接口客户端（以 product 服务身份调用）。
	iam *iamclient.Client
	// device 与 script 共用令牌源，二者与 iam 共用签名密钥，令牌受众不同。
	device devicev1.InternalServiceClient
	script *scriptclient.Client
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
	pools := []struct {
		name string
		cfg  db.Config
		dst  **db.DB
	}{
		{"postgres", cfg.DB, &in.db},
		{"postgres-dek", dekPoolConfig(cfg.DB), &in.dbDEK},
	}
	for i := range pools {
		p := &pools[i]
		pool, err := db.Open(ctx, p.cfg, db.WithName(p.name), db.WithRegisterer(a.Metrics()), db.WithClock(a.Clock()))
		if err != nil {
			return nil, fmt.Errorf("product: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		*p.dst = pool
	}
	a.Health().Register(in.db.Checker())

	if in.nats, err = mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock())); err != nil {
		return nil, fmt.Errorf("product: 连接 NATS: %w", err)
	}
	a.OnStop("nats", in.nats.Close)
	a.Health().Register(in.nats.Checker())
	// product 只经 outbox 发布到 DOMAIN 与 AUDIT，没有 durable consumer，因此不需要 DLQ（第 4 节）
	if err := mq.VerifyStreams(ctx, in.nats.JetStream(), mq.DomainStream(mq.StreamOptions{}),
		mq.AuditStream(mq.StreamOptions{})); err != nil {
		return nil, fmt.Errorf("product: DOMAIN / AUDIT stream 须由部署流程预先创建（MQ-11）: %w", err)
	}

	if in.kms, err = crypto.NewKMS(cfg.KMS, nil); err != nil {
		return nil, fmt.Errorf("product: 创建 KMS: %w", err)
	}
	if in.verifierKeys, in.keyPolicies, err = authn.NewVerifierKeys(cfg.PrincipalToken.Keys); err != nil {
		return nil, fmt.Errorf("product: principal_token.keys: %w", err)
	}
	if in.serviceKeys, err = serviceKeySet(cfg.ServiceToken); err != nil {
		return nil, err
	}
	tokens, err := iamclient.NewTokenSource(in.serviceKeys, cfg.PrincipalToken.PrincipalTokenConfig, conf.Name,
		a.Clock(), idgen.V7{})
	if err != nil {
		return nil, fmt.Errorf("product: %w", err)
	}
	if in.iam, err = iamclient.Dial(cfg.IAM, tokens); err != nil {
		return nil, fmt.Errorf("product: 连接 iam: %w", err)
	}
	a.OnStop("iam", in.iam.Close)
	if err := in.openClients(ctx, a, cfg); err != nil {
		return nil, err
	}
	in.identity = instanceID()
	return in, nil
}

// dekPoolConfig 由业务池配置派生 DEKStore 专用连接池配置：上限固定为 dekPoolMaxConns，
// 最少连接数置 0（按需建立），使业务池任意合法的 min_conns 都不会让 DEK 池配置非法。
func dekPoolConfig(business db.Config) db.Config {
	c := business
	c.MaxConns = dekPoolMaxConns
	c.MinConns = 0
	return c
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
		return nil, fmt.Errorf("product: service_token 密钥集: %w", err)
	}
	return set, nil
}

// elector 创建选举参与者（key 如 outbox.product）；共用 app 注册表中的选主指标（iot_leader_*）。
func (in *infra) elector(ctx context.Context, a *app.App, cfg leader.Config, key string) (*leader.Elector, error) {
	e, err := leader.New(ctx, in.nats.JetStream(), cfg, key, in.identity,
		leader.WithLogger(a.Logger()), leader.WithClock(a.Clock()), leader.WithMetrics(leader.NewMetrics(a.Metrics())))
	if err != nil {
		return nil, fmt.Errorf("product: 创建选举 %s: %w", key, err)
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

// openClients 使用同一个 iot-internal 令牌源。连接按需建立，脚本池不参与产品服务的就绪判定。
func (in *infra) openClients(ctx context.Context, a *app.App, cfg *conf.Config) error {
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, in.serviceKeys,
		a.Clock(), idgen.V7{})
	if err != nil {
		return fmt.Errorf("product: 创建内部令牌签发器: %w", err)
	}
	internalTokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return fmt.Errorf("product: 创建内部服务令牌源: %w", err)
	}
	conn, err := grpcx.Dial(cfg.Device, internalTokens)
	if err != nil {
		return fmt.Errorf("product: 连接 device: %w", err)
	}
	a.OnStop("device", func(context.Context) error { return conn.Close() })
	in.device = devicev1.NewInternalServiceClient(conn)

	in.script, err = scriptclient.NewWithContext(ctx, cfg.Script, internalTokens, a.Metrics(), a.Logger(),
		scriptclient.WithClock(a.Clock()))
	if err != nil {
		return fmt.Errorf("product: 创建脚本池客户端: %w", err)
	}
	a.OnStop("script", in.script.Close)
	return nil
}
