//go:build integration

package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taosdata/driver-go/v3/ws/unified"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
)

// adapterRegistration 只登记测试开始前通过 schema 管理器创建的表和列。
type adapterRegistration map[string]map[string]string

func (r adapterRegistration) Registered(context.Context, string) (map[string]map[string]string, error) {
	return r, nil
}

func (e *adapterPair) checkDrift(t *testing.T, beforeWrite func(*prometheus.Registry)) {
	t.Helper()
	ctx := t.Context()
	target := schema.ProductTable(adapterDatabase, schema.Key{TenantID: idgen.New(), ProductID: idgen.New()})
	columns := []schema.Column{{Name: "ts", Kind: "TIMESTAMP"}, {Name: "c_label", Kind: "VARCHAR", Width: 8}}
	tables := tdengine.Tables{Client: e.writer}
	require.NoError(t, tables.Ensure(ctx, schema.Plan{Target: target, Columns: columns}))
	expected := adapterRegistration{target.Stable: {}}
	require.NoError(t, schema.MergeRegistration(expected[target.Stable], columns))
	actual, err := e.reader.SuperTableColumns(ctx, adapterDatabase, target.Stable)
	require.NoError(t, err)
	assert.Equal(t, []string{"ts", "c_label"}, actual)

	reg := prometheus.NewRegistry()
	metrics, err := newWriterMetrics(reg)
	require.NoError(t, err)
	var diffs []schema.Drift
	checker := schema.Checker{
		Clock: clock.Real(), Databases: []string{adapterDatabase}, Tables: tables, Registry: expected,
		Report: func(d schema.Drift) { diffs = append(diffs, d) },
		Update: func(counts map[string]int, complete bool) { metrics.drift(time.Now(), counts, complete) },
	}
	require.NoError(t, checker.Check(ctx))
	require.Empty(t, diffs)
	require.Equal(t, map[string]float64{"stable": 0, "column": 0, "tag": 0, "width": 0}, gatherDrifts(t, reg))
	if beforeWrite != nil {
		beforeWrite(reg)
	}

	// 第一次写入须成功建表并得到确认，另从写入端核实确实有该采样点。
	at := time.Now().Add(-time.Minute).UnixMilli()
	line := fmt.Sprintf("unexpected_table,site=east reading=1i32 %d", at)
	require.NoError(t, e.ws.SchemalessInsert(1, line, unified.InfluxDBLineProtocol, "ms", 0, ""))
	var reading int
	query := fmt.Sprintf("SELECT reading FROM iot_d30.unexpected_table WHERE _ts = %d LIMIT 1", at)
	require.NoError(t, e.writer.DB().QueryRowContext(ctx, query).Scan(&reading))
	require.Equal(t, 1, reading)

	// 在真实产品表同时加标签、加列、加宽。3.4.3.9 的 schemaless 默认时间列为 _ts，
	// 在平台 ts 表已改结构后仍可能重试到超时。超时本身不能证明结构改变，须独立核对全部差异。
	line = fmt.Sprintf(`%s,external_tag=west c_extra=1i32,c_label=%q %d`, target.Stable, strings.Repeat("x", 47), at)
	err = e.ws.SchemalessInsert(2, line, unified.InfluxDBLineProtocol, "ms", 0, "")
	if errors.Is(err, unified.ErrSchemalessMessageTimeout) {
		t.Log("专用端点未在期限内确认产品表写入，核对已生效的结构变更")
	} else {
		require.NoError(t, err)
	}
	require.NoError(t, checker.Check(ctx))
	require.ElementsMatch(t, []schema.Drift{
		{Database: adapterDatabase, Stable: "unexpected_table", Kind: "stable"},
		{Database: adapterDatabase, Stable: target.Stable, Column: "c_extra", Kind: "column"},
		{Database: adapterDatabase, Stable: target.Stable, Column: "external_tag", Kind: "tag"},
		{Database: adapterDatabase, Stable: target.Stable, Column: "c_label", Kind: "width"},
	}, diffs)
	counts := gatherDrifts(t, reg)
	require.Equal(t, map[string]float64{"stable": 1, "column": 1, "tag": 1, "width": 1}, counts)
	after, _, err := tables.Actual(ctx, target)
	require.NoError(t, err)
	require.Contains(t, after, schema.Column{Name: "c_label", Kind: "VARCHAR", Width: 64})
}

// 从服务的注册表核对最终暴露的指标名和标签，避免只断言领域计数。
func gatherDrifts(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	out := make(map[string]float64)
	for _, family := range families {
		if family.GetName() != "iot_data_schema_drifts" {
			continue
		}
		for _, sample := range family.GetMetric() {
			require.Len(t, sample.GetLabel(), 1)
			label := sample.GetLabel()[0]
			require.Equal(t, "kind", label.GetName())
			out[label.GetValue()] = sample.GetGauge().GetValue()
		}
	}
	return out
}
