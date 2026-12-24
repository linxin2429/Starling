package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"slices"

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
	"github.com/linxin2429/Starling/services/pki/conf"
	"github.com/linxin2429/Starling/services/pki/internal/data"
)

// infra 是 pki 依赖的基础设施连接与密钥集（创建后立即登记到 app 的生命周期，LAY-32）。
type infra struct {
	db       *db.DB // 运行时连接（pki_app）
	platform *db.DB // 平台查询与 CRL 独立账号
	nats     *mq.Conn
	kms      crypto.KMS
	metrics  *data.Metrics
	// verifierKeys 与 keyPolicies 为内部主体令牌的验签公钥与 kid 策略（ADR-0027）。
	verifierKeys *authn.KeySet
	keyPolicies  map[string]authn.KeyPolicy
	// serviceKeys 为 pki 自身的服务身份签名密钥集。
	serviceKeys *authn.KeySet
	// iam 为 iam 内部接口客户端（以 pki 服务身份调用）。
	iam *iamclient.Client
	// device 与 iam 共用签名密钥，令牌受众不同。
	device devicev1.InternalServiceClient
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
		{"postgres-platform", cfg.DBPlatform, &in.platform},
	}
	for i := range pools {
		p := &pools[i]
		pool, err := db.Open(ctx, p.cfg, db.WithName(p.name), db.WithRegisterer(a.Metrics()), db.WithClock(a.Clock()))
		if err != nil {
			return nil, fmt.Errorf("pki: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		*p.dst = pool
	}
	// 平台池用于 CRL 出具和巡检，瞬时占满不应让绑定核验随之停止。共享环境启动时单独核对账号。
	a.Health().Register(in.db.Checker())

	if in.nats, err = mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock())); err != nil {
		return nil, fmt.Errorf("pki: 连接 NATS: %w", err)
	}
	a.OnStop("nats", in.nats.Close)
	a.Health().Register(in.nats.Checker())
	// pki 只经 outbox 发布到 DOMAIN 与 AUDIT，没有 durable consumer，因此不需要 DLQ（第 4 节）
	if err := mq.VerifyStreams(ctx, in.nats.JetStream(), mq.DomainStream(mq.StreamOptions{}),
		mq.AuditStream(mq.StreamOptions{})); err != nil {
		return nil, fmt.Errorf("pki: DOMAIN / AUDIT stream 须由部署流程预先创建（MQ-11）: %w", err)
	}

	if in.kms, err = crypto.NewKMS(cfg.KMS, nil); err != nil {
		return nil, fmt.Errorf("pki: 创建 KMS: %w", err)
	}
	if in.verifierKeys, in.keyPolicies, err = authn.NewVerifierKeys(cfg.PrincipalToken.Keys); err != nil {
		return nil, fmt.Errorf("pki: principal_token.keys: %w", err)
	}
	if in.serviceKeys, err = serviceKeySet(cfg.ServiceToken); err != nil {
		return nil, err
	}
	tokens, err := iamclient.NewTokenSource(in.serviceKeys, cfg.PrincipalToken.PrincipalTokenConfig, conf.Name,
		a.Clock(), idgen.V7{})
	if err != nil {
		return nil, fmt.Errorf("pki: %w", err)
	}
	if in.iam, err = iamclient.Dial(cfg.IAM, tokens); err != nil {
		return nil, fmt.Errorf("pki: 连接 iam: %w", err)
	}
	a.OnStop("iam", in.iam.Close)
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, in.serviceKeys,
		a.Clock(), idgen.V7{})
	if err != nil {
		return nil, fmt.Errorf("pki: 创建内部令牌签发器: %w", err)
	}
	deviceTokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return nil, fmt.Errorf("pki: 创建 device 服务令牌源: %w", err)
	}
	conn, err := grpcx.Dial(cfg.Device, deviceTokens)
	if err != nil {
		return nil, fmt.Errorf("pki: 连接 device: %w", err)
	}
	a.OnStop("device", func(context.Context) error { return conn.Close() })
	in.device = devicev1.NewInternalServiceClient(conn)
	in.identity = instanceID()
	return in, nil
}

// serviceKeySet 把 service_token 配置（kid → 私钥）转换为签名密钥集（只有 active 用于签名）。
func serviceKeySet(cfg conf.ServiceTokenConfig) (*authn.KeySet, error) {
	kids := slices.Sorted(maps.Keys(cfg.Keys))
	ks := authn.KeySetConfig{Active: cfg.Active}
	for _, kid := range kids {
		ks.Keys = append(ks.Keys, authn.KeyConfig{ID: kid, PrivateKey: cfg.Keys[kid].PrivateKey})
	}
	set, err := authn.NewKeySetFromConfig(ks)
	if err != nil {
		return nil, fmt.Errorf("pki: service_token 密钥集: %w", err)
	}
	return set, nil
}

// elector 创建选举参与者（key 如 outbox.pki）；共用 app 注册表中的选主指标（iot_leader_*）。
func (in *infra) elector(ctx context.Context, a *app.App, cfg leader.Config, key string) (*leader.Elector, error) {
	e, err := leader.New(ctx, in.nats.JetStream(), cfg, key, in.identity,
		leader.WithLogger(a.Logger()), leader.WithClock(a.Clock()), leader.WithMetrics(leader.NewMetrics(a.Metrics())))
	if err != nil {
		return nil, fmt.Errorf("pki: 创建选举 %s: %w", key, err)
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
