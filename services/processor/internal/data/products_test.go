package data

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type catalog struct {
	cfg   func(productclient.Key) (*productv1.ProductConfig, error)
	model func(int64) (*productv1.ResolveThingModelResponse, error)
}

func (c catalog) ResolveProductConfig(_ context.Context, key productclient.Key) (*productv1.ProductConfig, error) {
	return c.cfg(key)
}

func (c catalog) ResolveThingModel(_ context.Context, _, _ uuid.UUID, v int64) (*productv1.ResolveThingModelResponse, error) {
	return c.model(v)
}

func (c catalog) products(t testing.TB, clk clock.Clock) *Products {
	t.Helper()
	opts := productclient.DefaultOptions()
	opts.Clock = clk
	cache, err := productclient.NewCache(c, opts)
	require.NoError(t, err)
	return NewProducts(cache, productclient.CompiledOptions{}, clk)
}

func BenchmarkResolveOneHit(b *testing.B) {
	c := catalog{cfg: current, model: func(v int64) (*productv1.ResolveThingModelResponse, error) {
		return doc(v), nil
	}}
	p := c.products(b, clock.NewFake(time.Unix(5000, 0)))
	ctx, keys := b.Context(), []string{"Product1"}
	items, errs := p.Resolve(ctx, keys)
	require.Empty(b, errs)
	require.NotNil(b, items[keys[0]].Model.Validator)
	b.ReportAllocs()
	for b.Loop() {
		items, errs = p.Resolve(ctx, keys)
		if len(errs) != 0 || items[keys[0]].Model.Validator == nil {
			b.Fatal("未命中已预热产品")
		}
	}
}

func current(key productclient.Key) (*productv1.ProductConfig, error) {
	return &productv1.ProductConfig{
		TenantId: idgen.NewString(), ProductId: idgen.NewString(), ThingModelVersion: 1, Revision: 1, ProductKey: key.ProductKey,
		TopicClasses: []*productv1.TopicClass{
			{Path: "read", Access: productv1.TopicClass_ACCESS_SUB},
			{Path: "write", Access: productv1.TopicClass_ACCESS_ALL, ScriptEnabled: true},
			{Path: "data", Access: productv1.TopicClass_ACCESS_PUB},
		},
	}, nil
}

func doc(v int64) *productv1.ResolveThingModelResponse {
	const content = `{"schema":"starling.tsl/v1","properties":[{"identifier":"power","name":"计数","accessMode":"r","dataType":{"type":"bool"}}]}`
	return &productv1.ResolveThingModelResponse{
		Version: v, Content: content, ContentSha256: fmt.Sprintf("%x", sha256.Sum256([]byte(content))),
	}
}

func TestBadConfig(t *testing.T) {
	t.Parallel()
	key := productclient.ByProductKey("Product1")
	cfg, err := current(key)
	require.NoError(t, err)
	c, err := configuration(key, cfg)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"data": false, "write": true}, c.Publishers)
	_, err = configuration(key, nil)
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	cfg.ProductId = ""
	_, err = configuration(key, cfg)
	require.ErrorIs(t, err, biz.ErrProductCorrupted)
	cfg.TenantId = ""
	_, err = configuration(key, cfg)
	require.ErrorIs(t, err, biz.ErrProductCorrupted)
	_, _, err = compile("broken")
	require.Error(t, err)
	calls := 0
	bad := catalog{cfg: func(k productclient.Key) (*productv1.ProductConfig, error) {
		calls++
		if calls == 1 {
			return nil, productclient.ErrDataCorrupted
		}
		cfg, err := current(k)
		cfg.ThingModelVersion = 0
		return cfg, err
	}}
	clk := clock.NewFake(time.Unix(5000, 0))
	p := bad.products(t, clk)
	for range 2 {
		_, errs := p.Resolve(t.Context(), []string{"Product1"})
		require.ErrorIs(t, errs["Product1"], biz.ErrProductCorrupted)
	}
	require.Equal(t, 1, calls)
	clk.Advance(time.Minute)
	items, errs := p.Resolve(t.Context(), []string{"Product1"})
	require.Empty(t, errs)
	require.Len(t, items, 1)
	require.Equal(t, 2, calls)
}

func TestConcurrentProductKeys(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		first, second := make(chan struct{}), make(chan struct{})
		source := catalog{cfg: func(key productclient.Key) (*productv1.ProductConfig, error) {
			signal, wait := first, second
			if key.ProductKey == "Product2" {
				signal, wait = second, first
			}
			close(signal)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-wait:
			}
			if key.ProductKey == "Product2" {
				return nil, productclient.ErrDataCorrupted
			}
			cfg, err := current(key)
			cfg.ThingModelVersion = 0
			return cfg, err
		}}
		p := source.products(t, clock.Real())
		items, errs := p.Resolve(ctx, []string{"Product1", "Product2"})
		require.NoError(t, ctx.Err())
		require.Len(t, items, 1)
		require.Contains(t, items, "Product1")
		require.Len(t, errs, 1)
		require.ErrorIs(t, errs["Product2"], biz.ErrProductCorrupted)
	})
}

func TestBadModel(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(5000, 0))
	calls := 0
	source := catalog{cfg: current, model: func(v int64) (*productv1.ResolveThingModelResponse, error) {
		calls++
		if calls == 1 {
			return doc(v + 1), nil
		}
		return doc(v), nil
	}}
	p := source.products(t, clk)
	key := productclient.ByProductKey("Product1")
	for range 2 {
		item, err := p.resolve(t.Context(), key)
		require.NoError(t, err)
		require.ErrorIs(t, item.Model.Err, biz.ErrProductCorrupted)
		require.EqualValues(t, 1, item.Config.ModelVersion)
	}
	require.Equal(t, 1, calls)
	clk.Advance(time.Minute)
	for range 2 {
		item, err := p.resolve(t.Context(), key)
		require.NoError(t, err)
		require.NoError(t, item.Model.Err)
		require.NotNil(t, item.Model.Validator)
	}
	require.Equal(t, 2, calls)
}

func TestMissingModelRecheck(t *testing.T) {
	t.Parallel()
	key := productclient.ByProductKey("Product1")
	for _, tt := range []struct {
		name      string
		newer     bool
		err, want error
	}{
		{"未更新", false, nil, biz.ErrProductCorrupted},
		{"已更新", true, nil, nil},
		{"配置获取失败", false, context.DeadlineExceeded, biz.ErrProductUnavailable},
		{"产品已删除", false, errorx.NotFound("PRODUCT_NOT_FOUND", "已删除"), biz.ErrProductNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			n := 0
			tid, pid := idgen.NewString(), idgen.NewString()
			source := catalog{cfg: func(k productclient.Key) (*productv1.ProductConfig, error) {
				n++
				cfg, err := current(k)
				cfg.TenantId, cfg.ProductId = tid, pid
				if n == 2 {
					if tt.err != nil {
						return nil, tt.err
					}
					if tt.newer {
						cfg.ThingModelVersion = 2
						cfg.Revision = 2
					}
				}
				return cfg, err
			}, model: func(v int64) (*productv1.ResolveThingModelResponse, error) {
				if v == 1 {
					return nil, errorx.NotFound("PRODUCT_TSL_NOT_PUBLISHED", "版本不存在")
				}
				return doc(v), nil
			}}
			item, err := source.products(t, clock.Real()).resolve(t.Context(), key)
			if err == nil {
				err = item.Model.Err
			}
			require.ErrorIs(t, err, tt.want)
			require.Equal(t, 2, n)
			if tt.newer {
				require.NotNil(t, item.Model.Validator)
			}
		})
	}
}

func TestProbeRecentAndHealthy(t *testing.T) {
	t.Parallel()
	clk := clock.Real()
	c := breaker(t, clk, "product", CircuitPolicy{Failures: 4, ProbeInterval: time.Second, MaxProbeInterval: time.Minute})
	src := NewProductSource(catalog{
		cfg: func(k productclient.Key) (*productv1.ProductConfig, error) {
			if k.ProductKey == "Product1" {
				return current(k)
			}
			return nil, errorx.Internal("INTERNAL", "回源失败")
		},
		model: func(int64) (*productv1.ResolveThingModelResponse, error) {
			return nil, errorx.Internal("INTERNAL", "单个产品损坏").WithMetadata("cause", "data_corrupted")
		},
	}, c)
	require.Equal(t, "processor-probe-product", src.Name())
	for range 4 {
		_, err := src.ResolveThingModel(t.Context(), idgen.New(), idgen.New(), 1)
		require.ErrorIs(t, productFailure(err), biz.ErrProductCorrupted)
	}
	require.False(t, c.gates[0].Paused())
	_, err := src.ResolveProductConfig(t.Context(), productclient.ByProductKey("Product1"))
	require.NoError(t, err)
	for _, name := range []string{"Product2", "Product2", "Product3", "Product4", "Product5"} {
		_, err = src.ResolveProductConfig(t.Context(), productclient.ByProductKey(name))
		require.ErrorIs(t, productFailure(err), biz.ErrProductUnavailable)
	}
	require.True(t, c.gates[0].Paused())
	_, err = src.ResolveThingModel(t.Context(), idgen.New(), idgen.New(), 1)
	require.ErrorIs(t, err, biz.ErrProductUnavailable)
	require.Len(t, src.targets(), 4)
	require.True(t, src.probe(t.Context()))
	delete(src.last, false)
	require.False(t, src.probe(t.Context()))
}

// 其他产品正常时，持续失败的产品要能单独认定，否则遥测分区会一直等待它。整体故障时不能这样认定。
func TestSourceIsolatesFailingProduct(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	c := breaker(t, clk, "product", CircuitPolicy{
		Failures: 3, CloseSuccesses: 1, ProbeInterval: time.Second, MaxProbeInterval: time.Minute,
	})
	var calls int
	down := map[string]bool{"Product1": true}
	src := NewProductSource(catalog{cfg: func(k productclient.Key) (*productv1.ProductConfig, error) {
		if k.ProductKey == "Product1" {
			calls++
		}
		if down[k.ProductKey] {
			return nil, errorx.Internal("INTERNAL", "回源失败")
		}
		return current(k)
	}}, c)
	resolve := func(name string) error {
		_, err := src.ResolveProductConfig(t.Context(), productclient.ByProductKey(name))
		return productFailure(err)
	}
	require.NoError(t, resolve("Product2"))
	for range 2 * failingTimes {
		require.NotErrorIs(t, resolve("Product1"), biz.ErrProductFailing, "期间没有其他产品成功，不能区分整体故障")
		clk.Advance(failingFor)
		if c.breaker.Load() == nil {
			require.ErrorIs(t, resolve("Product2"), biz.ErrProductUnavailable, "熔断后不回源")
			c.restore(<-c.wake)
		}
	}
	for range failingTimes - 1 {
		require.NoError(t, resolve("Product2"))
		require.NotErrorIs(t, resolve("Product1"), biz.ErrProductFailing)
	}
	require.NoError(t, resolve("Product2"))
	require.ErrorIs(t, resolve("Product1"), biz.ErrProductFailing)
	require.ErrorIs(t, resolve("Product1"), biz.ErrProductUnavailable, "其他消费者仍按依赖不可用重试")

	before := calls
	require.ErrorIs(t, resolve("Product1"), biz.ErrProductFailing)
	require.Equal(t, before, calls, "间隔内不回源")
	for range 5 {
		clk.Advance(failingRetry)
		require.ErrorIs(t, resolve("Product1"), biz.ErrProductFailing)
	}
	require.Equal(t, before+5, calls)
	require.False(t, c.gates[0].Paused(), "已认定的产品不再触发熔断")

	delete(down, "Product1")
	clk.Advance(failingRetry)
	require.NoError(t, resolve("Product1"))
	require.Empty(t, src.failing)

	for i := range 2 * failingMax {
		src.failed(originRequest{key: productclient.ByProductKey(strconv.Itoa(i))})
	}
	require.Len(t, src.failing, failingMax)
}

func TestSelectedThresholdAndRevision(t *testing.T) {
	t.Parallel()
	key := productclient.ByProductKey("Product1")
	cfg, err := current(key)
	require.NoError(t, err)
	cfg.Revision = 27
	cfg.Runtime = &productv1.RuntimeConfig{}
	resolved, err := configuration(key, cfg)
	require.NoError(t, err)
	require.EqualValues(t, 27, resolved.Revision)
	require.Equal(t, time.Hour, resolved.EffectiveThreshold())
	for _, limit := range []time.Duration{time.Minute, 7 * 24 * time.Hour} {
		cfg.Runtime.LateThreshold = durationpb.New(limit)
		resolved, err = configuration(key, cfg)
		require.NoError(t, err)
		require.Equal(t, limit, resolved.EffectiveThreshold())
	}
	for _, limit := range []time.Duration{0, time.Minute - time.Nanosecond, 7*24*time.Hour + time.Nanosecond} {
		cfg.Runtime.LateThreshold = durationpb.New(limit)
		_, err = configuration(key, cfg)
		require.ErrorIs(t, err, biz.ErrProductCorrupted)
	}
}
