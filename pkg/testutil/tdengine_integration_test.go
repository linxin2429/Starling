//go:build integration

package testutil

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/network"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/tdx"
)

func TestDnodeProbe(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"ready", `{"code":0,"data":[[1]],"rows":1}`, true},
		{"cluster", `{"code":0,"data":[[3]],"rows":1}`, true},
		{"starting", `{"code":0,"data":[[0]],"rows":1}`, false},
		{"noCode", `{"data":[[1]]}`, false},
		{"serverError", `{"code":820,"data":[[1]]}`, false},
		{"missing", `{"code":0}`, false},
		{"empty", `{"code":0,"data":[[]]}`, false},
		{"extra", `{"code":0,"data":[[1],[1]]}`, false},
		{"invalid", `{"code":0,"data":[["ready"]]}`, false},
		{"broken", `{"code":0,"data":`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, hasReadyDnode(strings.NewReader(tc.body)))
		})
	}
}

// 首个建库请求不设置额外等待或业务重试。
func TestTDengineFirstDatabase(t *testing.T) {
	ctx := t.Context()
	nw, err := network.New(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, nw.Remove(context.WithoutCancel(ctx))) })
	start := func(name string) *TDengine {
		t.Helper()
		node, err := StartTDengine(ctx, WithTDengineNetwork(nw, name), WithTDengineEnv(map[string]string{"TAOS_FIRST_EP": "tda:6030"}))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, node.Terminate(context.WithoutCancel(ctx))) })
		return node
	}
	server := start("tda")
	cfg := tdx.DefaultConfig()
	cfg.User, cfg.Password = TDengineUser, TDenginePassword
	cfg.Endpoints = []string{server.Endpoint}
	c, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	_, err = c.EnsureDatabase(ctx, tdx.DatabaseOptions{
		Name: "startup", KeepDays: 30, DurationDays: 1, Replica: 1, CacheModel: tdx.CacheModelBoth,
	})
	require.NoError(t, err)

	// 顺序加入第二个 dnode，确认启动探针兼容多节点共享的 taosAdapter 查询。
	start("tdb")
	require.Eventually(t, func() bool {
		var n int
		err := c.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.ins_dnodes WHERE status = 'ready' AND support_vnodes > 0").Scan(&n)
		return err == nil && n == 2
	}, time.Minute, 500*time.Millisecond)
}
