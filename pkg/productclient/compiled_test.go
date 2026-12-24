package productclient

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

func TestCompiledKeysAndCapacity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts CompiledOptions
	}{
		{"按条目数", CompiledOptions{MaxEntries: 2}},
		{"按字节数", CompiledOptions{MaxBytes: 8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newCacheEnv(t)
			e.res.models = func(_ context.Context, v int64) (*productv1.ResolveThingModelResponse, error) {
				return modelOf(v, strconv.FormatInt(v, 10)), nil
			}
			var calls int
			cc := NewCompiledCache(e.cache, func(doc string) (string, int64, error) {
				calls++
				return doc, 4, nil
			}, tc.opts)
			run := func(tenant, product uuid.UUID, v int64, expected int) {
				t.Helper()
				got, err := cc.Get(t.Context(), tenant, product, v)
				require.NoError(t, err)
				assert.Equal(t, strconv.FormatInt(v, 10), got)
				assert.Equal(t, expected, calls)
			}
			run(tenantA, productA, 1, 1)
			run(tenantA, productA, 2, 2)
			run(tenantA, productA, 1, 2)
			run(uuid.New(), productA, 1, 3)
			run(tenantA, productA, 1, 3)
			run(tenantA, productA, 2, 4)
			run(tenantA, uuid.New(), 2, 5)
			assert.Equal(t, 4, e.res.modelCalls, "编译结果淘汰后仍可命中文档")
		})
	}
}

func TestCompiledSingleflight(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.models = func(_ context.Context, v int64) (*productv1.ResolveThingModelResponse, error) {
		return modelOf(v, "model"), nil
	}
	var calls atomic.Int64
	started, release := make(chan struct{}, 1), make(chan struct{})
	cc := NewCompiledCache(e.cache, func(doc string) (string, int64, error) {
		if calls.Add(1) == 1 {
			started <- struct{}{}
			<-release
		}
		return doc, 10, nil
	}, CompiledOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := cc.Get(ctx, tenantA, productA, 1)
		done <- err
	}()
	<-started
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			got, err := cc.Get(t.Context(), tenantA, productA, 1)
			assert.NoError(t, err)
			assert.Equal(t, "model", got)
		})
	}
	close(release)
	wg.Wait()
	assert.Equal(t, int64(1), calls.Load())
	assert.Equal(t, 1, e.res.modelCalls)
	assert.GreaterOrEqual(t, DefaultMaxEntries, 40000)
	assert.GreaterOrEqual(t, DefaultMaxThingModels, 20000)
	assert.Equal(t, 20000, cc.items.capacity)
	assert.Equal(t, 256<<20, cc.items.maxCost)
}

func TestCompiledSizeAndError(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.models = func(_ context.Context, v int64) (*productv1.ResolveThingModelResponse, error) {
		if v == 5 {
			return nil, errDown
		}
		return modelOf(v, strconv.FormatInt(v, 10)), nil
	}
	errCompile := errors.New("文档解析失败")
	calls := map[string]int{}
	cc := NewCompiledCache(e.cache, func(doc string) (string, int64, error) {
		calls[doc]++
		switch doc {
		case "1":
			return doc, 4, nil
		case "2":
			return doc, 5, nil
		case "3":
			return doc, -1, nil
		default:
			return "", 0, errCompile
		}
	}, CompiledOptions{MaxBytes: 4})
	for range 2 {
		for v := int64(1); v <= 5; v++ {
			got, err := cc.Get(t.Context(), tenantA, productA, v)
			switch v {
			case 1, 2:
				require.NoError(t, err)
				assert.Equal(t, strconv.FormatInt(v, 10), got)
			case 3:
				require.Error(t, err)
				assert.NotErrorIs(t, err, ErrDataCorrupted)
			case 4:
				require.ErrorIs(t, err, ErrDataCorrupted)
				assert.ErrorIs(t, err, errCompile)
			case 5:
				require.ErrorIs(t, err, errDown)
				assert.NotErrorIs(t, err, ErrDataCorrupted)
			}
		}
	}
	assert.Equal(t, map[string]int{"1": 1, "2": 2, "3": 2, "4": 2}, calls, "超大条目不会挤出常规条目，失败不缓存")
	_, err := cc.Get(t.Context(), uuid.Nil, productA, 1)
	require.Error(t, err)
	missing := NewCompiledCache[string](e.cache, nil, CompiledOptions{})
	_, err = missing.Get(t.Context(), tenantA, productA, 1)
	require.Error(t, err)
}

func TestCorruptionThroughResolver(t *testing.T) {
	t.Parallel()
	internal := errorx.Internal(errorx.ReasonInternal, "不可用")
	for _, tc := range []struct {
		name    string
		err     error
		corrupt bool
	}{
		{"指定数据损坏", fmt.Errorf("product: %w", internal.WithMetadata("cause", "data_corrupted")), true},
		{"没有原因", internal, false},
		{"其他原因", internal.WithMetadata("cause", "other"), false},
		{"非 INTERNAL", errDown.WithMetadata("cause", "data_corrupted"), false},
		{"已分类", ErrDataCorrupted, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newCacheEnv(t)
			e.res.returns(keyA, tc.err)
			e.res.models = func(_ context.Context, _ int64) (*productv1.ResolveThingModelResponse, error) { return nil, tc.err }
			_, cfgErr := e.cache.Config(t.Context(), keyA)
			_, modelErr := e.cache.ThingModel(t.Context(), tenantA, productA, 1)
			for _, err := range []error{cfgErr, modelErr} {
				assert.ErrorIs(t, err, tc.err)
				assert.Equal(t, tc.corrupt, errors.Is(err, ErrDataCorrupted))
			}
		})
	}
}

func TestCompiledReloadsCorruptVersion(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	var versionOneCalls atomic.Int32
	e.res.models = func(_ context.Context, v int64) (*productv1.ResolveThingModelResponse, error) {
		if v == 1 && versionOneCalls.Add(1) == 1 {
			return modelOf(v, "corrupt"), nil
		}
		return modelOf(v, "fixed"), nil
	}
	cc := NewCompiledCache(e.cache, func(doc string) (string, int64, error) {
		if doc == "corrupt" {
			return "", 0, errors.New("物模型解析失败")
		}
		return doc, int64(len(doc)), nil
	}, CompiledOptions{})
	other, err := e.cache.ThingModel(t.Context(), tenantA, productA, 2)
	require.NoError(t, err)
	_, err = cc.Get(t.Context(), tenantA, productA, 1)
	require.ErrorIs(t, err, ErrDataCorrupted)
	assert.Equal(t, int32(1), versionOneCalls.Load(), "解析失败不会触发即时重试")
	gotOther, err := e.cache.ThingModel(t.Context(), tenantA, productA, 2)
	require.NoError(t, err)
	assert.Same(t, other, gotOther, "不应移除其他版本")
	for range 2 {
		got, err := cc.Get(t.Context(), tenantA, productA, 1)
		require.NoError(t, err)
		assert.Equal(t, "fixed", got)
	}
	assert.Equal(t, int32(2), versionOneCalls.Load())
	assert.Equal(t, 3, e.res.modelCalls)
}

func TestLateCompilationFailureKeepsReloadedVersion(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.MaxThingModels = 1 })
	old, fixed := modelOf(1, "corrupt"), modelOf(1, "repaired")
	var loads atomic.Int32
	e.res.models = func(_ context.Context, v int64) (*productv1.ResolveThingModelResponse, error) {
		if v != 1 {
			return modelOf(v, "other"), nil
		}
		if loads.Add(1) == 1 {
			return old, nil
		}
		return fixed, nil
	}
	started, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	cc := NewCompiledCache(e.cache, func(doc string) (string, int64, error) {
		if doc == old.Content {
			close(started)
			<-release
			return "", 0, errors.New("编译失败")
		}
		return doc, int64(len(doc)), nil
	}, CompiledOptions{})
	done := make(chan error, 1)
	go func() {
		_, err := cc.Get(t.Context(), tenantA, productA, 1)
		done <- err
	}()
	<-started
	// 旧编译尚未完成，容量淘汰后另一个读者已回源读到修复后的同版本文档。
	_, err := e.cache.ThingModel(t.Context(), tenantA, productA, 2)
	require.NoError(t, err)
	reloaded, err := e.cache.ThingModel(t.Context(), tenantA, productA, 1)
	require.NoError(t, err)
	require.Same(t, fixed, reloaded)
	resume()
	require.ErrorIs(t, <-done, ErrDataCorrupted)
	got, err := cc.Get(t.Context(), tenantA, productA, 1)
	require.NoError(t, err)
	assert.Equal(t, fixed.Content, got)
	assert.Equal(t, int32(2), loads.Load(), "迟到的失败不应导致新文档被重复加载")
}
