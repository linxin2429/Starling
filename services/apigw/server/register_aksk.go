package server

import (
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// registerAKSK 是 AK/SK 认证的装配钩子（设计第 5.2、7.2、8.5、8.6 节，D7）：AK 进程内缓存、经 iam_internal 的
// ResolveAccessKey 回源、回源限额（akres 层 + 每副本全局令牌桶）、nonce 存储与 AccessKeyAuth；租户段预过滤与 nonce 之后的
// 判定复用 T2 的 Guard。返回 dom.iam.app.changed 的广播组件（复用 T2 的共享 NATS 连接，不计入就绪）。
func registerAKSK(w *wireCtx) ([]app.Component, error) {
	if w.revocation == nil {
		return nil, errors.New("apigw: AK/SK 装配依赖吊销阶段的 Guard 与 NATS 连接（registerRevocation 须先执行）")
	}
	a, cfg, in := w.app, w.cfg, w.infra
	cache, err := data.NewAccessKeyCache(cfg.AccessKeyCache.MaxEntries, a.Clock(), in.metrics)
	if err != nil {
		return nil, err
	}
	resolver, err := data.NewAccessKeyResolver(in.iamInternal, cfg.IAMInternal.Timeout)
	if err != nil {
		return nil, err
	}
	rlm, err := w.rateLimitMetrics()
	if err != nil {
		return nil, err
	}
	limits, err := data.NewResolveLimits(in.cache.UniversalClient, rlm, in.metrics, a.Clock(), data.ResolveLimitsConfig{
		IP: cfg.RateLimit.AccessKeyResolveIP, Global: cfg.RateLimit.AccessKeyResolveGlobal, Layer: layerConfig(w),
	})
	if err != nil {
		return nil, err
	}
	guard := w.revocation.guard
	keys, err := biz.NewAccessKeys(cache, resolver, guard, limits, in.metrics, a.Clock(),
		biz.AccessKeysConfig{TTL: cfg.AccessKeyCache.TTL})
	if err != nil {
		return nil, err
	}
	nonces, err := data.NewNonceStore(in.cache.UniversalClient, in.metrics)
	if err != nil {
		return nil, err
	}
	auth, err := service.NewAccessKeyAuth(service.AccessKeyAuthConfig{
		Window: cfg.AKSK.Window, MaxBodyBytes: cfg.Gateway.MaxBodyBytes,
	}, keys, nonces, guard, a.Clock())
	if err != nil {
		return nil, fmt.Errorf("apigw: 创建 AK/SK 认证: %w", err)
	}
	w.stages.accessKeys = auth
	return []app.Component{appChangedBroadcast(w, cache)}, nil
}

// appChangedBroadcast 返回 dom.iam.app.changed 的广播订阅组件（设计第 9 节）：失效列出的 AK 或整个租户。Broadcast 在每次
// 订阅经服务器确认之后清空缓存（订阅生效之前的失效消息收不到；此前开始的回源由失效代数阻止写入），NATS 重连与 slow
// consumer 时同样清空。广播对象只创建一次（重复创建会重复注册指标），组件出错后由共享连接按退避重新运行。
func appChangedBroadcast(w *wireCtx, cache *data.AccessKeyCache) app.Component {
	logger, reg := w.app.Logger(), w.app.Metrics()
	var bc *iamclient.Broadcast // 只在该组件的 goroutine 中访问
	return w.revocation.nats.Component("iam-broadcast", func(conn *mq.Conn) (app.Component, error) {
		if bc != nil {
			return bc, nil
		}
		b, err := iamclient.NewBroadcast(conn, logger, []iamclient.Handler{iamclient.NewAppChangedHandler(cache)},
			iamclient.WithRegisterer(reg))
		if err != nil {
			return nil, err
		}
		bc = b
		return bc, nil
	})
}

// rateLimitMetrics 返回进程内共享的 iot_ratelimit_requests_total（首次调用时注册）：AK 回源限额与 T4 的各限流层共用，
// 以 limiter 标签区分。
func (w *wireCtx) rateLimitMetrics() (*ratelimit.Metrics, error) {
	if w.rlMetrics == nil {
		m, err := ratelimit.NewMetrics(w.app.Metrics())
		if err != nil {
			return nil, err
		}
		w.rlMetrics = m
	}
	return w.rlMetrics, nil
}

// layerConfig 返回分布式限流层的公共参数（ratelimit.valkey_timeout / degraded_divisor / local_capacity）。
func layerConfig(w *wireCtx) data.LayerConfig {
	rl := w.cfg.RateLimit
	return data.LayerConfig{
		ValkeyTimeout: rl.ValkeyTimeout, DegradedDivisor: rl.DegradedDivisor, LocalCapacity: rl.LocalCapacity,
	}
}
