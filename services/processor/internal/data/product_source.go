package data

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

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

const (
	// failingTimes 与 failingFor 是认定单个产品故障的下限。每次失败之间都要有其他产品回源成功，
	// 产品服务整体不可用时因此不会累计。隔离会使规则服务登记整个分区的缺口，影响其他租户的窗口，而且要人工恢复，
	// 所以先等待 10 分钟，让告警后的处置有机会完成。原始日志能缓冲约 20 分钟，等待不会丢数据。
	failingTimes = 5
	failingFor   = 10 * time.Minute
	// failingRetry 是认定之后重新回源的间隔，恢复后最多晚这么久生效。
	failingRetry = 10 * time.Second
	// failingForget 之后的失败重新累计，不与很久以前的失败相加。
	failingForget = time.Hour
	failingMax    = 1024
)

// failure 记录一个产品的连续失败，回源成功后删除。
type failure struct {
	times       int
	since, last time.Time
	served      uint64 // 上次累计时其他产品的回源成功次数
}

func (f *failure) isolated() bool {
	return f.times >= failingTimes && f.last.Sub(f.since) >= failingFor
}

// ProductSource 只在产品缓存真实回源时计算连续失败，命中、数据损坏和模型编译都不触发熔断。
type ProductSource struct {
	raw     productclient.Resolver
	circuit *Circuit
	mu      sync.Mutex
	recent  []originRequest
	last    map[bool]originRequest
	served  map[bool]uint64 // 配置与物模型分别计算：一类接口故障时，另一类的成功不能作为依据
	failing map[originRequest]*failure
}

// NewProductSource 将配置和物模型读取接入同一回源保护。
func NewProductSource(raw productclient.Resolver, circuit *Circuit) *ProductSource {
	return &ProductSource{
		raw: raw, circuit: circuit, last: make(map[bool]originRequest),
		served: make(map[bool]uint64), failing: make(map[originRequest]*failure),
	}
}

// Name 是后台探测组件名。
func (*ProductSource) Name() string { return "processor-probe-product" }

// Run 仅在回源熔断打开后通过绕过缓存的只读调用探测恢复。
func (s *ProductSource) Run(ctx context.Context) error { return s.circuit.watch(ctx, s.probe) }

// ResolveProductConfig 以产品键或租户与产品 ID 读取配置。
func (s *ProductSource) ResolveProductConfig(ctx context.Context,
	key productclient.Key,
) (cfg *productv1.ProductConfig, err error) {
	err = s.call(originRequest{key: key}, func() (err error) {
		cfg, err = s.raw.ResolveProductConfig(ctx, key)
		return err
	})
	return cfg, err
}

// ResolveThingModel 读取指定版本的模型。
func (s *ProductSource) ResolveThingModel(ctx context.Context, tenant, id uuid.UUID, version int64) (
	doc *productv1.ResolveThingModelResponse, err error,
) {
	err = s.call(originRequest{key: productclient.ByID(tenant, id), version: version}, func() (err error) {
		doc, err = s.raw.ResolveThingModel(ctx, tenant, id, version)
		return err
	})
	return doc, err
}

// call 执行一次回源。已认定故障的产品按间隔重试且不计入熔断，否则它会反复暂停其他产品的处理。
func (s *ProductSource) call(req originRequest, fn func() error) error {
	isolated, due := s.isolated(req)
	switch {
	case !isolated:
		done, err := s.circuit.allow()
		if err != nil {
			return biz.ErrProductUnavailable
		}
		return s.report(req, done, fn())
	case !due:
		return biz.ErrProductFailing
	case s.circuit.breaker.Load() == nil:
		return biz.ErrProductUnavailable
	default:
		return s.report(req, func(error) {}, fn())
	}
}

func (s *ProductSource) isolated(req originRequest) (isolated, due bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.failing[req]
	if f == nil || !f.isolated() {
		return false, false
	}
	return true, s.circuit.clock.Since(f.last) >= failingRetry
}

// failed 累计一次失败，返回是否认定为单个产品的故障。
func (s *ProductSource) failed(req originRequest) bool {
	now, served := s.circuit.clock.Now(), s.served[req.version != 0]
	f := s.failing[req]
	if f == nil || now.Sub(f.last) > failingForget {
		if len(s.failing) >= failingMax {
			for k := range s.failing {
				delete(s.failing, k)
				break
			}
		}
		s.failing[req] = &failure{since: now, last: now, served: served}
		return false
	}
	if f.last = now; served > f.served {
		f.times++
		f.served = served
	}
	return f.isolated()
}

func (s *ProductSource) succeeded(req originRequest) {
	s.served[req.version != 0]++
	delete(s.failing, req)
}

func productFailure(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, biz.ErrProductFailing):
		return biz.ErrProductFailing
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

func (s *ProductSource) report(req originRequest, done func(error), err error) error {
	if !errors.Is(productFailure(err), biz.ErrProductUnavailable) {
		s.mu.Lock()
		if err == nil {
			s.last[req.version != 0] = req
		}
		s.succeeded(req)
		s.mu.Unlock()
		done(nil)
		return err
	}
	s.mu.Lock()
	if i := slices.Index(s.recent, req); i >= 0 {
		s.recent = slices.Delete(s.recent, i, i+1)
	}
	s.recent = append(s.recent, req)
	if len(s.recent) > 3 {
		s.recent = s.recent[1:]
	}
	isolated := s.failed(req)
	s.mu.Unlock()
	done(biz.ErrProductUnavailable)
	if isolated || s.circuit.breaker.Load() == nil {
		s.circuit.logger.Warn("产品回源不可用", "product", req.key.String(), "version", req.version,
			"reason", errorx.ReasonOf(err), "isolated", isolated)
	}
	if isolated {
		return fmt.Errorf("%w: %w", biz.ErrProductFailing, err)
	}
	return err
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
				s.mu.Lock()
				s.succeeded(req)
				s.mu.Unlock()
				once.Do(func() { ok = true; cancel() })
			}
		})
	}
	group.Wait()
	return ok
}
