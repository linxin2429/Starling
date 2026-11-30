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
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/data"
)

// infra 是 iam 依赖的基础设施连接与密钥集（创建后立即登记到 app 的生命周期，LAY-32）。
type infra struct {
	db         *db.DB // 运行时连接（iam_app）
	dbDEK      *db.DB // DEKStore 专用连接池
	dbPlatform *db.DB // 平台任务连接池（未配置时为 nil）
	dbMigrate  *db.DB // 迁移账号连接（partman）
	cache      *cache.Client
	nats       *mq.Conn
	kms        crypto.KMS
	metrics    *data.Metrics
	// userKeys 为用户访问令牌签名密钥集（iam 独占私钥）。
	userKeys *authn.KeySet
	// verifierKeys 与 keyPolicies 为内部主体令牌的验签公钥与 kid 策略（ADR-0027）。
	verifierKeys *authn.KeySet
	keyPolicies  map[string]authn.KeyPolicy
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
		{"postgres-dek", cfg.DBDEK, &in.dbDEK},
		{"postgres-migrate", cfg.Migrate.Config, &in.dbMigrate},
	}
	if cfg.PlatformPoolEnabled() {
		pools = append(pools, struct {
			name string
			cfg  db.Config
			dst  **db.DB
		}{"postgres-platform", cfg.DBPlatform, &in.dbPlatform})
	}
	for i := range pools {
		p := &pools[i]
		pool, err := db.Open(ctx, p.cfg, db.WithName(p.name), db.WithRegisterer(a.Metrics()), db.WithClock(a.Clock()))
		if err != nil {
			return nil, fmt.Errorf("iam: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		*p.dst = pool
	}
	a.Health().Register(in.db.Checker())

	if in.cache, err = cache.Open(cfg.Cache, cache.WithName("valkey"), cache.WithRegisterer(a.Metrics())); err != nil {
		return nil, fmt.Errorf("iam: 连接 Valkey: %w", err)
	}
	a.OnStop("valkey", func(context.Context) error { return in.cache.Close() })
	// Valkey 只告警不影响就绪：不可用时按设计第 13 节降级（进程内限额与计数、需要验证码的登录 fail closed）。

	if in.nats, err = mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock())); err != nil {
		return nil, fmt.Errorf("iam: 连接 NATS: %w", err)
	}
	a.OnStop("nats", in.nats.Close)
	a.Health().Register(in.nats.Checker())
	// DLQ 同样须预先存在：缺失时 iam-audit 的永久错误无法进入死信，只能反复重投。
	if err := mq.VerifyStreams(ctx, in.nats.JetStream(), mq.DomainStream(mq.StreamOptions{}),
		mq.AuditStream(mq.StreamOptions{}), mq.DLQStream(mq.StreamOptions{})); err != nil {
		return nil, fmt.Errorf("iam: DOMAIN / AUDIT / DLQ stream 须由部署流程预先创建（MQ-11）: %w", err)
	}

	if in.kms, err = crypto.NewKMS(cfg.KMS, nil); err != nil {
		return nil, fmt.Errorf("iam: 创建 KMS: %w", err)
	}
	if in.userKeys, err = userKeySet(cfg.JWT); err != nil {
		return nil, err
	}
	if in.verifierKeys, in.keyPolicies, err = authn.NewVerifierKeys(cfg.PrincipalToken.Keys); err != nil {
		return nil, fmt.Errorf("iam: principal_token.keys: %w", err)
	}
	in.identity = instanceID()
	return in, nil
}

// userKeySet 把 jwt 配置（kid → 密钥）转换为密钥集：配置了私钥的密钥按私钥加载（只有 active 用于签名）。
func userKeySet(cfg conf.JWTConfig) (*authn.KeySet, error) {
	kids := make([]string, 0, len(cfg.Keys))
	for kid := range cfg.Keys {
		kids = append(kids, kid)
	}
	sort.Strings(kids) // JWKS 输出顺序稳定
	ks := authn.KeySetConfig{Active: cfg.Active}
	for _, kid := range kids {
		k := cfg.Keys[kid]
		kc := authn.KeyConfig{ID: kid, PrivateKey: k.PrivateKey}
		if k.PrivateKey == "" {
			kc.PublicKey = k.PublicKey
		}
		ks.Keys = append(ks.Keys, kc)
	}
	set, err := authn.NewKeySetFromConfig(ks)
	if err != nil {
		return nil, fmt.Errorf("iam: jwt 密钥集: %w", err)
	}
	return set, nil
}

// elector 创建选举参与者（key 如 outbox.iam）；各选举共用 app 注册表中的选主指标（iot_leader_*）。
func (in *infra) elector(ctx context.Context, a *app.App, cfg leader.Config, key string) (*leader.Elector, error) {
	e, err := leader.New(ctx, in.nats.JetStream(), cfg, key, in.identity,
		leader.WithLogger(a.Logger()), leader.WithClock(a.Clock()), leader.WithMetrics(leader.NewMetrics(a.Metrics())))
	if err != nil {
		return nil, fmt.Errorf("iam: 创建选举 %s: %w", key, err)
	}
	return e, nil
}

// instanceID 返回实例标识：主机名（K8s 中为 Pod 名）加随机后缀，避免同名进程互相顶替。
func instanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "iam"
	}
	b := make([]byte, 4)
	_, _ = rand.Read(b) // crypto/rand.Read 不会失败
	return host + "-" + hex.EncodeToString(b)
}
