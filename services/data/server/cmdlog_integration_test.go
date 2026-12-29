//go:build integration

package server

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type commandProjection struct {
	Tenant   string `json:"tenant_id"`
	Product  string `json:"product_id"`
	Device   string `json:"device_id"`
	MID      string `json:"mid"`
	TimeMS   int64  `json:"ts_ms"`
	Revision int64  `json:"revision"`
	State    string `json:"state"`
}

func (r *writerRig) checkCommandLog(t *testing.T, mid uuid.UUID, at time.Time, revision int64, want string) {
	t.Helper()
	query := r.query("iot_d30", schema.Commands, tdx.Col("tenant_id"), tdx.Col("product_id"), tdx.Col("device_id"),
		tdx.Col("mid"), tdx.Col("ts"), tdx.Col("revision"), tdx.Col("state")).WhereIn("mid", idgen.Compact(mid))
	rows, _, err := tdx.QueryRows(t.Context(), r.admin, query, func(row *sql.Rows) (commandProjection, error) {
		var got commandProjection
		var ts time.Time
		err := row.Scan(&got.Tenant, &got.Product, &got.Device, &got.MID, &ts, &got.Revision, &got.State)
		got.TimeMS = ts.UnixMilli()
		return got, err
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, revision, rows[0].Revision)
	// 以 command 表投影的夹具代表权威来源，测试不引入 data 直连 command 业务库的权限。
	source := commandProjection{
		Tenant: r.tenant.String(), Product: r.product.String(), Device: r.device.String(),
		MID: mid.String(), TimeMS: at.UnixMilli(), Revision: 6, State: "sent",
	}
	require.Equal(t, []string{want}, compareCommandLog(t, r.pg.App, source, rows))
}

func (r *writerRig) checkProjectionErrors(t *testing.T) {
	t.Helper()
	source := commandProjection{
		Tenant: r.tenant.String(), Product: r.product.String(), Device: r.device.String(),
		MID: idgen.NewString(), TimeMS: time.Now().UnixMilli(), Revision: 6, State: "sent",
	}
	check := func(rows []commandProjection, want ...string) {
		t.Helper()
		require.ElementsMatch(t, want, compareCommandLog(t, r.pg.App, source, rows))
	}
	check(nil, "missing")
	check([]commandProjection{source, source}, "duplicate")
	check(slices.Repeat([]commandProjection{source}, 201), "invalid")
	row := source
	row.Tenant = idgen.NewString()
	check([]commandProjection{source, row}, "invalid")
	row = source
	row.TimeMS += 2
	check([]commandProjection{row}, "invalid")
	row.TimeMS--
	check([]commandProjection{row}, "wrong_key")
	row = source
	row.Revision++
	check([]commandProjection{row}, "ahead")
	row = source
	row.State = "delivered"
	check([]commandProjection{row}, "conflict")
	row.MID = idgen.NewString()
	check([]commandProjection{row}, "missing", "unknown")
}

func compareCommandLog(t *testing.T, pool *db.DB, source commandProjection, rows []commandProjection) []string {
	t.Helper()
	stmt, err := os.ReadFile("../../../docs/ops/command-log-check.sql")
	require.NoError(t, err)
	pgRows, err := json.Marshal([]commandProjection{source})
	require.NoError(t, err)
	tdRows, err := json.Marshal(rows)
	require.NoError(t, err)
	var results []string
	err = pool.InTx(db.WithTenant(t.Context(), source.Tenant), func(ctx context.Context) error {
		var checks []struct{ Result string }
		err := pool.Conn(ctx).Raw(string(stmt), source.Tenant, source.Product, source.Device,
			source.TimeMS, source.TimeMS+2, string(pgRows), string(tdRows)).Scan(&checks).Error
		results = make([]string, 0, len(checks))
		for _, check := range checks {
			results = append(results, check.Result)
		}
		return err
	}, db.ReadOnly())
	require.NoError(t, err)
	return results
}
