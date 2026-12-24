//go:build integration

package data

import (
	"context"
	"crypto/rand"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// TestSchemaObserver 核实只读账号可观测实际列及实际字节宽度，避免提前读取 PG 中的目标结构。
func TestSchemaObserver(t *testing.T) {
	ctx := t.Context()
	node, err := testutil.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Terminate(context.Background())) })
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{node.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	admin, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	for _, db := range tdx.DatabaseSpecs() {
		_, err := admin.EnsureDatabase(ctx, tdx.DatabaseOptions{
			Name: db.Name, KeepDays: db.KeepDays, DurationDays: db.DurationDays,
			Replica: 1, CacheModel: tdx.CacheModelBoth, VGroups: 1,
		})
		require.NoError(t, err)
	}
	password := rand.Text() + "tA4!"
	_, err = admin.CreateBusinessAccount(ctx, tdx.ReaderAccount, password)
	require.NoError(t, err)
	p := publisher{
		clk: clock.Real(), database: "iot_d30", password: password,
		adapter: endpoint{base: "http://" + node.Endpoint, client: &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}}},
	}
	t.Cleanup(p.adapter.client.CloseIdleConnections)
	id := idgen.New()
	stable := tdx.SuperTable{DB: p.database, Name: "prop_" + idgen.Compact(id), Tags: []tdx.Column{
		{Name: "tenant_id", Type: tdx.Varchar(36)}, {Name: "product_id", Type: tdx.Varchar(36)}, {Name: "device_id", Type: tdx.Varchar(36)},
	}}
	for _, want := range []shape{{Width: 16}, {Width: 16, Added: true}, {Width: 256, Added: true}} {
		stable.Columns = []tdx.Column{{Name: "ts", Type: tdx.TypeTimestamp}, {Name: "c_label", Type: tdx.Varchar(int(want.Width))}}
		if want.Added {
			stable.Columns = append(stable.Columns, tdx.Column{Name: "c_voltage", Type: tdx.TypeDouble})
		}
		start := p.clk.Now()
		_, err = admin.EnsureSuperTable(ctx, stable)
		require.NoError(t, err)
		delay, err := p.observe(ctx, "products/"+id.String(), want, start)
		require.NoError(t, err)
		require.Positive(t, delay)
	}
}
