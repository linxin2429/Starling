package data

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type originRequest struct {
	key     productclient.Key
	version int64
}

// ProductSource 只在产品缓存真实回源时计算连续失败，命中、数据损坏和模型编译都不触发熔断。
type ProductSource struct {
	raw     productclient.Resolver
	circuit *Circuit
	mu      sync.Mutex
	recent  []originRequest
	last    map[bool]originRequest
}

// NewProductSource 将配置和物模型读取接入同一回源保护。
func NewProductSource(raw productclient.Resolver, circuit *Circuit) *ProductSource {
	return &ProductSource{raw: raw, circuit: circuit, last: make(map[bool]originRequest)}
}

// Name 是后台探测组件名。
func (*ProductSource) Name() string { return "processor-probe-product" }

// Run 仅在回源熔断打开后通过绕过缓存的只读调用探测恢复。
func (s *ProductSource) Run(ctx context.Context) error { return s.circuit.watch(ctx, s.probe) }

// ResolveProductConfig 以产品键或租户与产品 ID 读取配置。
func (s *ProductSource) ResolveProductConfig(ctx context.Context,
	key productclient.Key,
) (*productv1.ProductConfig, error) {
	done, err := s.circuit.allow()
	if err != nil {
		return nil, biz.ErrProductUnavailable
	}
	cfg, err := s.raw.ResolveProductConfig(ctx, key)
	s.report(originRequest{key: key}, done, err)
	return cfg, err
}

// ResolveThingModel 读取指定版本的模型。
func (s *ProductSource) ResolveThingModel(ctx context.Context, tenant, id uuid.UUID, version int64) (
	*productv1.ResolveThingModelResponse, error,
) {
	done, err := s.circuit.allow()
	if err != nil {
		return nil, biz.ErrProductUnavailable
	}
	doc, err := s.raw.ResolveThingModel(ctx, tenant, id, version)
	s.report(originRequest{key: productclient.ByID(tenant, id), version: version}, done, err)
	return doc, err
}

func productFailure(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, productclient.ErrDataCorrupted),
		errorx.CodeOf(err) == errorx.CodeInternal && errorx.From(err).Metadata()["cause"] == "data_corrupted":
		return biz.ErrProductCorrupted
	case errorx.CodeOf(err) == errorx.CodeNotFound:
		return biz.ErrProductNotFound
	case errorx.ReasonOf(err) == "PRODUCT_TSL_NOT_PUBLISHED":
		return biz.ErrProductNotFound
	default:
		return biz.ErrProductUnavailable
	}
}

func (s *ProductSource) report(req originRequest, done func(error), err error) {
	unavailable := errors.Is(productFailure(err), biz.ErrProductUnavailable)
	s.mu.Lock()
	if unavailable {
		if i := slices.Index(s.recent, req); i >= 0 {
			s.recent = slices.Delete(s.recent, i, i+1)
		}
		s.recent = append(s.recent, req)
		if len(s.recent) > 3 {
			s.recent = s.recent[1:]
		}
	} else if err == nil {
		s.last[req.version != 0] = req
	}
	s.mu.Unlock()
	if unavailable {
		done(biz.ErrProductUnavailable)
		if s.circuit.breaker.Load() == nil {
			s.circuit.logger.Warn("产品回源不可用", "product", req.key.String(), "version", req.version,
				"reason", errorx.ReasonOf(err))
		}
		return
	}
	done(nil)
}

func (s *ProductSource) targets() []originRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := slices.Clone(s.recent)
	for _, r := range s.recent {
		if req, ok := s.last[r.version != 0]; ok && !slices.Contains(items, req) {
			items = append(items, req)
		}
	}
	return items
}

func (s *ProductSource) probe(ctx context.Context) bool {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var group sync.WaitGroup
	var once sync.Once
	ok := false
	for _, req := range s.targets() {
		group.Go(func() {
			var err error
			if req.version == 0 {
				_, err = s.raw.ResolveProductConfig(ctx, req.key)
			} else {
				_, err = s.raw.ResolveThingModel(ctx, req.key.TenantID, req.key.ProductID, req.version)
			}
			if !errors.Is(productFailure(err), biz.ErrProductUnavailable) {
				once.Do(func() { ok = true; cancel() })
			}
		})
	}
	group.Wait()
	return ok
}
