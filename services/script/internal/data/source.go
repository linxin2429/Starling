// Package data 提供脚本源码缓存、回源校验和执行期度量。
package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"golang.org/x/sync/singleflight"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/cache"
)

// ProductClient 由 pkg/productclient 实现，仅以 script 的服务身份读取已发布版本。
type ProductClient interface {
	ResolveProductScript(ctx context.Context, tenantID, productID uuid.UUID, version int64,
	) (*productv1.ProductScript, error)
}

// Sources 按租户、产品与版本隔离源码。负缓存独立计量，避免大量无效查询挤占正常版本的空间。
type Sources struct {
	clk      clock.Clock
	client   ProductClient
	metrics  *Metrics
	group    singleflight.Group
	mu       sync.Mutex
	versions *cache.LRU[biz.Key, biz.Source]
	failures *cache.LRU[biz.Key, negative]
}

type negative struct {
	err   error
	until time.Time
}

// NewSources 创建一个副本的缓存。
func NewSources(clk clock.Clock, client ProductClient, metrics *Metrics, entries, size int) *Sources {
	return &Sources{
		clk: clk, client: client, metrics: metrics,
		versions: cache.New[biz.Key, biz.Source](entries, size),
		failures: cache.New[biz.Key, negative](1024, 1024),
	}
}

func (s *Sources) cached(k biz.Key) (biz.Source, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if src, ok := s.versions.Get(k); ok {
		return src, true, nil
	}
	if v, ok := s.failures.Get(k); ok && s.clk.Now().Before(v.until) {
		return biz.Source{}, true, v.err
	}
	return biz.Source{}, false, nil
}

// Load 合并同版本回源。只有真正发起 RPC 的调用者传递追踪上下文，取消等待不会中断回填。
func (s *Sources) Load(ctx context.Context, k biz.Key, fn biz.Function) (biz.Source, error) {
	if src, ok, err := s.cached(k); ok {
		s.metrics.source.WithLabelValues("hit").Inc()
		return src, err
	}
	key := k.TenantID.String() + "/" + k.ProductID.String() + "/" + strconv.FormatInt(k.Version, 10)
	pending := s.group.DoChan(key, func() (any, error) {
		if src, ok, err := s.cached(k); ok {
			s.metrics.source.WithLabelValues("hit").Inc()
			return src, err
		}
		call, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		return s.fetch(call, k, fn)
	})
	select {
	case <-ctx.Done():
		return biz.Source{}, ctx.Err()
	case res := <-pending:
		src, _ := res.Val.(biz.Source)
		return src, res.Err
	}
}

func (s *Sources) fetch(ctx context.Context, k biz.Key, fn biz.Function) (biz.Source, error) {
	ctx, span := otel.Tracer("script").Start(ctx, "script.LoadSource")
	defer span.End()
	span.SetAttributes(
		attribute.String("iot.tenant_id", k.TenantID.String()),
		attribute.String("iot.product_id", k.ProductID.String()),
		attribute.Int64("script.version", k.Version),
	)
	script, err := s.client.ResolveProductScript(ctx, k.TenantID, k.ProductID, k.Version)
	result, err := verify(k, script, err)
	s.metrics.source.WithLabelValues(result).Inc()
	if result == "mismatch" {
		s.metrics.logger(k, fn).ErrorContext(ctx, "产品脚本版本或摘要不一致")
	}
	if err != nil {
		span.SetStatus(codes.Error, errorx.ReasonOf(err))
		if !errorx.IsReason(err, errorx.ReasonUnavailable) {
			s.mu.Lock()
			s.failures.Put(k, negative{err: err, until: s.clk.Now().Add(10 * time.Second)}, 1)
			s.mu.Unlock()
		}
		return biz.Source{}, err
	}
	src := biz.Source{Code: script.GetSource()}
	s.mu.Lock()
	s.versions.Put(k, src, len(src.Code))
	s.mu.Unlock()
	return src, nil
}

func verify(k biz.Key, script *productv1.ProductScript, err error) (string, error) {
	switch {
	case errorx.IsReasonOf(err, productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND),
		errorx.IsReasonOf(err, productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_SCRIPT_NOT_FOUND):
		return "not_found", k.NotFound()
	case err != nil:
		return "error", biz.ErrUnavailable.WithMetadata("retry_after_ms", "2000")
	case script.GetVersion() != k.Version:
		return "mismatch", biz.ErrSourceMismatch
	case len(script.GetSource()) > biz.MaxSource:
		return "error", k.CompileFailed()
	}
	digest := sha256.Sum256([]byte(script.GetSource()))
	if hex.EncodeToString(digest[:]) != script.GetSourceSha256() {
		return "mismatch", biz.ErrSourceMismatch
	}
	if script.GetSource() == "" {
		// 空源码不含入口，不能构造空的 LOAD 帧并将协议错误算成子进程崩溃。
		return "error", k.CompileFailed()
	}
	return "loaded", nil
}
