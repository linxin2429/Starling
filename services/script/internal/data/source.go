// Package data 提供脚本源码缓存、回源校验和执行期度量。
package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/cache"
)

// ProductClient 由 pkg/productclient 实现，仅以 script 的服务身份读取已发布版本。
type ProductClient interface {
	ResolveProductScript(ctx context.Context, tenantID, productID uuid.UUID, version int64,
	) (*productv1.ProductScript, error)
}

// RuleClient 以规则专池的服务身份读取已发布脚本。
type RuleClient interface {
	ResolveRuleScript(context.Context, *rulev1.ResolveRuleScriptRequest, ...grpc.CallOption,
	) (*rulev1.ResolveRuleScriptResponse, error)
}

// Sources 按租户、来源与版本隔离源码。负缓存独立计量，避免大量无效查询挤占正常版本的空间。
type Sources struct {
	clk      clock.Clock
	client   ProductClient
	rule     RuleClient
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

// NewRuleSources 只连接 rule，按租户、规则、版本、节点和摘要隔离。
func NewRuleSources(clk clock.Clock, client RuleClient, metrics *Metrics, entries, size int) *Sources {
	s := NewSources(clk, nil, metrics, entries, size)
	s.rule = client
	return s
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
	if k.IsRule() != (fn == biz.RuleTransform) || (k.IsRule() && (!k.ValidRule(false) || s.rule == nil)) ||
		(!k.IsRule() && s.client == nil) {
		return biz.Source{}, biz.ErrInvalidInput
	}
	if src, ok, err := s.cached(k); ok {
		s.metrics.source.WithLabelValues("hit").Inc()
		return src, err
	}
	key := k.TenantID.String() + "/" + k.ProductID.String() + "/" + strconv.FormatInt(k.Version, 10)
	if k.IsRule() {
		key = k.TenantID.String() + "/rule/" + k.RuleID.String() + "/" + k.VersionID.String() + "/" + k.NodeID +
			"/" + hex.EncodeToString(k.SourceSHA256[:])
	}
	pending := s.group.DoChan(key, func() (any, error) {
		if src, ok, err := s.cached(k); ok {
			s.metrics.source.WithLabelValues("hit").Inc()
			return src, err
		}
		timeout := time.Second
		if limit, ok := ctx.Deadline(); k.IsRule() && ok {
			timeout = min(timeout, s.clk.Until(limit))
		}
		call, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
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
	span.SetAttributes(attribute.String("iot.tenant_id", k.TenantID.String()))
	var code, result string
	var err error
	if k.IsRule() {
		span.SetAttributes(attribute.String("iot.rule_id", k.RuleID.String()),
			attribute.String("rule.version_id", k.VersionID.String()), attribute.String("rule.node_id", k.NodeID))
		code, result, err = s.resolveRule(ctx, k)
	} else {
		span.SetAttributes(attribute.String("iot.product_id", k.ProductID.String()),
			attribute.Int64("script.version", k.Version))
		script, resolveErr := s.client.ResolveProductScript(ctx, k.TenantID, k.ProductID, k.Version)
		result, err = verify(k, script, resolveErr)
		code = script.GetSource()
	}
	s.metrics.source.WithLabelValues(result).Inc()
	if result == "mismatch" {
		s.metrics.logger(k, fn).ErrorContext(ctx, "脚本版本或摘要不一致")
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
	src := biz.Source{Code: code}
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

// resolveRule 同时核对请求摘要、不可变版本所声明的摘要和 UTF-8 原文字节摘要。
func (s *Sources) resolveRule(ctx context.Context, k biz.Key) (string, string, error) {
	digest := hex.EncodeToString(k.SourceSHA256[:])
	res, err := s.rule.ResolveRuleScript(principal.WithToken(ctx, ""), &rulev1.ResolveRuleScriptRequest{
		TenantId: k.TenantID.String(), RuleId: k.RuleID.String(), VersionId: k.VersionID.String(), NodeId: k.NodeID,
		SourceSha256: digest,
	})
	code := res.GetSource()
	switch {
	case errorx.IsCode(err, errorx.CodeNotFound):
		return "", "not_found", k.NotFound()
	case err != nil:
		return "", "error", biz.ErrUnavailable.WithMetadata("retry_after_ms", "2000")
	case code == "" || len(code) > biz.MaxSource || !utf8.ValidString(code):
		return "", "error", k.CompileFailed()
	case res.GetSourceSha256() != digest || sha256.Sum256([]byte(code)) != k.SourceSHA256:
		return "", "mismatch", biz.ErrSourceMismatch
	}
	return code, "loaded", nil
}
