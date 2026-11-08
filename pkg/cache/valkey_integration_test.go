//go:build integration

package cache_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/dengxinlin/iot-platform/pkg/cache"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/testutil"
)

var vk *testutil.Valkey

// TestMain 为整个包启动一次 Valkey 容器；各测试使用独立的 key 前缀（TEST-26）。
func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	var err error
	vk, err = testutil.StartValkey(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	if err := vk.Terminate(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

func randomHex(t *testing.T) string {
	t.Helper()
	b := make([]byte, 8)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return hex.EncodeToString(b)
}

func config(user, password string) cache.Config {
	c := cache.DefaultConfig("it")
	c.Addrs = []string{vk.Addr}
	c.Username, c.Password = user, password
	return c
}

func TestValkeyClient(t *testing.T) {
	ctx := t.Context()
	reg := prometheus.NewRegistry()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	c, err := cache.Open(config("", vk.Password), cache.WithRegisterer(reg), cache.WithTracerProvider(tp))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	require.NoError(t, c.Checker().Check(ctx))
	prefix := "it:" + randomHex(t) + ":"
	require.NoError(t, c.Set(ctx, prefix+"k", "v", time.Minute).Err())
	got, err := c.Get(ctx, prefix+"k").Result()
	require.NoError(t, err)
	assert.Equal(t, "v", got)

	_, err = c.Get(ctx, prefix+"missing").Result()
	assert.True(t, cache.IsNil(err))
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(cache.MapError(err)))

	mfs, err := reg.Gather()
	require.NoError(t, err)
	var total float64
	for _, mf := range mfs {
		if mf.GetName() == "iot_cache_pool_total_conns" {
			total = mf.GetMetric()[0].GetGauge().GetValue()
		}
	}
	assert.Positive(t, total, "连接池指标应反映已建立的连接")

	ended := rec.Ended()
	names := make([]string, 0, len(ended))
	for _, s := range ended {
		names = append(names, s.Name())
		for _, kv := range s.Attributes() {
			assert.NotEqual(t, "db.statement", string(kv.Key), "不记录命令参数")
			assert.NotEqual(t, "db.query.text", string(kv.Key), "不记录命令参数")
		}
	}
	assert.Contains(t, names, "set")
	assert.Contains(t, names, "get")
}

// 按服务建 ACL 用户、按 key 前缀授权（设计文档 §5.5），越权访问被拒绝。
func TestValkeyACL(t *testing.T) {
	ctx := t.Context()
	admin, err := cache.Open(config("", vk.Password), cache.WithName("admin"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	user, password := "svc_"+randomHex(t), randomHex(t)
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", user, "on", ">"+password, "~iot:sess:*", "+@all").Err())
	t.Cleanup(func() { _ = admin.Do(context.Background(), "ACL", "DELUSER", user).Err() })

	svc, err := cache.Open(config(user, password), cache.WithName("svc"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })
	require.NoError(t, svc.Checker().Check(ctx))
	require.NoError(t, svc.Set(ctx, "iot:sess:"+randomHex(t), "1", time.Minute).Err())
	err = svc.Set(ctx, "iot:dp:"+randomHex(t), "1", time.Minute).Err()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "NOPERM")

	wrong, err := cache.Open(config(user, "wrong-"+password), cache.WithName("wrong"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = wrong.Close() })
	require.Error(t, wrong.Checker().Check(ctx), "错误口令时就绪检查失败")
}
