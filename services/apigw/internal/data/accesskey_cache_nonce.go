package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// NonceKeyPrefix 是 AK/SK nonce 的键前缀（设计第 7.1 节：iot:nonce:apigw:<AK>:<nonce>，TTL 为 2 × aksk.window）。
const NonceKeyPrefix = "iot:nonce:apigw:"

// StateErrorMetrics 记录 Valkey 状态读写失败（Metrics 实现）。
type StateErrorMetrics interface {
	StateStoreError(op string)
}

// NonceStore 是 apigw 的 authn.NonceStore（设计 D4）：每次 Claim 由 stateValkeyCallTimeout（200ms）限定（覆盖取连接、
// 建连重拨与命令重试，pkg/authn 内部不设上限）；失败计 state_store_errors{op="write"} 并返回 biz.ErrStateUnavailable
// （503，Retry-After 1）。nonce 不等待落盘，部分丢失由纪元兜底（ADR-0031 约定 8，残余见设计第 13 节 R-6）。
type NonceStore struct {
	inner   authn.NonceStore
	metrics StateErrorMetrics
}

var _ authn.NonceStore = (*NonceStore)(nil)

// NewNonceStore 创建 nonce 存储；rdb 为请求路径的 Valkey 客户端。
func NewNonceStore(rdb redis.UniversalClient, metrics StateErrorMetrics) (*NonceStore, error) {
	if metrics == nil {
		return nil, errors.New("apigw: nonce 存储需要指标")
	}
	inner, err := authn.NewValkeyNonceStore(rdb, NonceKeyPrefix)
	if err != nil {
		return nil, err
	}
	return &NonceStore{inner: inner, metrics: metrics}, nil
}

// Claim 实现 authn.NonceStore。
func (s *NonceStore) Claim(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	fresh, err := s.inner.Claim(ctx, key, ttl)
	if err != nil {
		s.metrics.StateStoreError(OpWrite)
		return false, fmt.Errorf("%w: 占用 nonce: %w", biz.ErrStateUnavailable, err)
	}
	return fresh, nil
}
