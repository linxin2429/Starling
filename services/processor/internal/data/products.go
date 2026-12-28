package data

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// Products 在配置快照上选择对应的已编译校验器。损坏的配置或版本只负缓存一分钟。
type Products struct {
	cache  *productclient.Cache
	models *productclient.CompiledCache[*tsl.Validator]
	clock  clock.Clock
	mu     sync.Mutex
	broken map[originRequest]time.Time
}

// NewProducts 创建带容量与内存上限的物模型编译缓存。
func NewProducts(cache *productclient.Cache, opts productclient.CompiledOptions, clk clock.Clock) *Products {
	return &Products{
		cache: cache, models: productclient.NewCompiledCache(cache, compile, opts), clock: clk,
		broken: make(map[originRequest]time.Time),
	}
}

func compile(doc string) (*tsl.Validator, int64, error) {
	m, err := tsl.ParseCanonical([]byte(doc))
	if err != nil {
		return nil, 0, err
	}
	v, err := tsl.Compile(m)
	if err != nil {
		return nil, 0, err
	}
	size := v.Size()
	return v, size, nil
}

func (p *Products) isBroken(key originRequest) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.clock.Now().Before(p.broken[key]) {
		return true
	}
	delete(p.broken, key)
	return false
}

func (p *Products) markBroken(key originRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.broken) >= 20000 {
		for k := range p.broken {
			delete(p.broken, k)
			break
		}
	}
	p.broken[key] = p.clock.Now().Add(time.Minute)
}

// Resolve 并发获取批内不同产品。等候方可超时返回，共享缓存中的回源在自身时限内继续。
func (p *Products) Resolve(ctx context.Context, keys []string) (map[string]biz.Product, map[string]error) {
	found := make(map[string]biz.Product, len(keys))
	errs := make(map[string]error)
	store := func(key string, v biz.Product, err error) {
		if err != nil {
			errs[key] = err
		} else {
			found[key] = v
		}
	}
	if len(keys) == 1 {
		key := keys[0]
		v, err := p.resolve(ctx, productclient.ByProductKey(key))
		store(key, v, err)
		return found, errs
	}
	var mu sync.Mutex
	var group sync.WaitGroup
	for _, key := range keys {
		group.Go(func() {
			v, err := p.resolve(ctx, productclient.ByProductKey(key))
			mu.Lock()
			defer mu.Unlock()
			store(key, v, err)
		})
	}
	group.Wait()
	return found, errs
}

func (p *Products) resolve(ctx context.Context, key productclient.Key) (biz.Product, error) {
	request := originRequest{key: key}
	if p.isBroken(request) {
		return biz.Product{}, biz.ErrProductCorrupted
	}
	cfg, err := p.cache.Config(ctx, key)
	if err != nil {
		cause := productFailure(err)
		if errors.Is(cause, biz.ErrProductCorrupted) {
			p.markBroken(request)
		}
		return biz.Product{}, cause
	}
	return p.snapshot(ctx, key, cfg, true)
}

// Recheck 对未命中的属性、事件或自定义 Topic 限速复核。
func (p *Products) Recheck(ctx context.Context, pk string) (biz.Product, bool, error) {
	key := productclient.ByProductKey(pk)
	cfg, newer, err := p.cache.Recheck(ctx, key)
	if err != nil || !newer {
		return biz.Product{}, false, productFailure(err)
	}
	v, err := p.snapshot(ctx, key, cfg, false)
	return v, err == nil, err
}

func (p *Products) snapshot(ctx context.Context, key productclient.Key, cfg *productv1.ProductConfig, refresh bool) (
	biz.Product, error,
) {
	config, err := configuration(key, cfg)
	if err != nil {
		return biz.Product{}, err
	}
	v := biz.Product{Config: config}
	if config.ModelVersion == 0 {
		return v, nil
	}
	ref := originRequest{key: productclient.ByID(config.TenantID, config.ProductID), version: config.ModelVersion}
	if p.isBroken(ref) {
		v.Model.Err = biz.ErrProductCorrupted
		return v, nil
	}
	v.Model.Validator, err = p.models.Get(ctx, config.TenantID, config.ProductID, config.ModelVersion)
	v.Model.Err = productFailure(err)
	if errors.Is(v.Model.Err, biz.ErrProductNotFound) {
		if refresh {
			newer, changed, checkErr := p.Recheck(ctx, key.ProductKey)
			if checkErr != nil {
				if errors.Is(checkErr, biz.ErrProductNotFound) {
					return biz.Product{}, checkErr
				}
				v.Model.Err = checkErr
				return v, nil
			}
			if changed {
				return newer, nil
			}
		}
		v.Model.Err = biz.ErrProductCorrupted
	}
	if errors.Is(v.Model.Err, biz.ErrProductCorrupted) {
		p.markBroken(ref)
	}
	return v, nil
}

func configuration(key productclient.Key, cfg *productv1.ProductConfig) (biz.ProductConfig, error) {
	if cfg.GetProductKey() != key.ProductKey {
		return biz.ProductConfig{}, biz.ErrEnvelopeInvalid
	}
	tid, err := uuid.Parse(cfg.GetTenantId())
	if err != nil || tid == uuid.Nil {
		return biz.ProductConfig{}, biz.ErrProductCorrupted
	}
	id, err := uuid.Parse(cfg.GetProductId())
	if err != nil || id == uuid.Nil {
		return biz.ProductConfig{}, biz.ErrProductCorrupted
	}
	r := cfg.GetRuntime()
	if d := r.GetLateThreshold(); d != nil &&
		(d.CheckValid() != nil || d.AsDuration() < time.Minute || d.AsDuration() > 7*24*time.Hour) {
		return biz.ProductConfig{}, biz.ErrProductCorrupted
	}
	c := biz.ProductConfig{
		Revision: cfg.GetRevision(),
		TenantID: tid, ProductID: id, ModelVersion: cfg.GetThingModelVersion(), ScriptVersion: cfg.GetScriptVersion(),
		Debounce: r.GetOfflineDebounce().AsDuration(), LateThreshold: r.GetLateThreshold().AsDuration(),
		Lenient: r.GetValidationMode() == productv1.RuntimeConfig_VALIDATION_MODE_LENIENT,
		Debug:   r.GetDebugEnabled(), DeviceLog: r.GetDeviceLogEnabled(), NumericID: r.GetNumericIdCompat(),
	}
	if len(cfg.TopicClasses) > 0 {
		c.Publishers = make(map[string]bool)
		for _, tc := range cfg.TopicClasses {
			if tc.GetAccess() == productv1.TopicClass_ACCESS_PUB || tc.GetAccess() == productv1.TopicClass_ACCESS_ALL {
				c.Publishers[tc.GetPath()] = tc.GetScriptEnabled()
			}
		}
	}
	return c, nil
}
