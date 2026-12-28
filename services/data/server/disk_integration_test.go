//go:build integration

package server

import (
	"bytes"
	"encoding/json/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// tdTransitionLog 统计熔断由打开转为恢复中的实际次数，不能用失败重试数替代。
type tdTransitionLog struct {
	recoveries atomic.Int64
}

func (l *tdTransitionLog) Write(raw []byte) (int, error) {
	if bytes.Contains(raw, []byte("写入依赖熔断状态变化")) {
		var fields struct {
			Dependency string        `json:"dependency"`
			State      circuit.State `json:"state"`
		}
		if err := json.Unmarshal(raw, &fields); err == nil && fields.Dependency == "tdengine" && fields.State == circuit.Recovering {
			l.recoveries.Add(1)
		}
	}
	return len(raw), nil
}

func (r *writerRig) lowDisk(t *testing.T, at time.Time) func() {
	t.Helper()
	// 限制故障范围为容器内专用的 2176 MiB tmpfs。只把可用空间压低至服务端 2 GiB 阈值以下。
	r.execTD(t, `cd /var/lib/taos
test "$(stat -f -c %T .)" = tmpfs
test "$(df -B1 --output=size . | tail -1)" -eq 2281701376
fallocate -l 192M .data-pressure`)
	release := sync.OnceFunc(func() { r.execTD(t, "rm /var/lib/taos/.data-pressure") })
	t.Cleanup(release)
	b := &tdx.Batch{
		DB: "iot_d30", STable: r.stable(), Kind: "prop", Columns: []string{"ts", "c_rpm"},
		TagNames: []string{"tenant_id", "product_id", "device_id"}, Tables: []tdx.TableRows{{
			Name: "p_" + idgen.Compact(r.device), Tags: []string{idgen.Compact(r.tenant), idgen.Compact(r.product), idgen.Compact(r.device)},
			Rows: [][]any{{at, 8}},
		}},
	}
	require.EventuallyWithT(t, func(tt *assert.CollectT) {
		_, err := r.admin.WriteBatch(t.Context(), b)
		code, ok := tdx.ServerCode(err)
		require.True(tt, ok, "等待空间不足错误，实际为 %v", err)
		require.Equal(tt, int32(0x012e), code)
		require.ErrorIs(tt, err, tdx.ErrUnavailable)
	}, 30*time.Second, 500*time.Millisecond)
	return release
}

func (r *writerRig) diskPressure(t *testing.T, duration time.Duration) {
	t.Helper()
	u := r.run(t, "low-disk", conf.UnitWriter)
	r.ready(t)
	r.ensureModel(t, 1)
	at := time.Now().UTC().Truncate(time.Millisecond)
	ack := r.send(t, r.property(at, rpm(8)))
	r.acked(t, ack, service.WriterTD, service.WriterLatest)
	r.latest(t, 8, true)
	before := u.transitions.recoveries.Load()
	release := r.lowDisk(t, at)
	ack = r.send(t, r.property(at.Add(time.Second), rpm(9)))
	r.acked(t, ack, service.WriterLatest)
	r.latest(t, 9, true)
	u.waitGauge(t, tdGauge, 2)
	reads := &tdengine.Reads{Client: r.admin}
	verify := func() {
		require.NoError(t, reads.Probe(t.Context()))
		values, err := reads.Load(t.Context(), ingest.Device{TenantID: r.tenant, ProductID: r.product, DeviceID: r.device},
			route.Database{Name: "iot_d30", KeepDays: 30}, schema.Directory{
				"rpm": {ID: "rpm", Columns: []schema.Field{{Name: "c_rpm", Type: tsl.TypeInt}}},
			}, time.Now())
		require.NoError(t, err)
		require.True(t, values.AllColumns)
		require.Len(t, values.Points, 1)
		require.Equal(t, int64(8), values.Points[0].Value)
	}
	verify()
	r.noRedelivery(t, service.WriterTD, 2*duration, verify)
	if duration >= 5*time.Minute {
		attempts := u.transitions.recoveries.Load() - before
		t.Logf("磁盘空间不足期间，实际进入恢复中 %d 次", attempts)
		require.GreaterOrEqual(t, attempts, int64(10))
	}
	release()
	r.acked(t, ack, service.WriterTD)
	require.Equal(t, 2, r.rows(t, "iot_d30", r.stable()))
	require.Greater(t, u.transitions.recoveries.Load(), before)
}
