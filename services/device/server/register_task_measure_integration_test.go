//go:build integration

package server

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// TestTaskMeasurements 测量第 19 节 T5 行要求记入改动记录的数据（只输出、不对墙钟断言，TEST-02；IOT_DEVICE_LATENCY=1 时
// 运行）：1 万行导入的耗时与 relay 吞吐、导入期间禁用另一租户设备的 access_revoked 发布延迟（第 10 节「总量」），以及 10 万行
// 导出的耗时与分片数。
func TestTaskMeasurements(t *testing.T) {
	if os.Getenv("IOT_DEVICE_LATENCY") != "1" {
		t.Skip("设置 IOT_DEVICE_LATENCY=1 运行（约 1～2 分钟，输出记入改动记录 0067）")
	}
	e := newTaskEnv(t)

	// 导入期间的 access_revoked 发布延迟：订阅 core 主题，从禁用响应计到收到消息
	victimTenant := idgen.New()
	victimProduct := e.putProduct(victimTenant, "b2C3d4E5f6G", productv1.NodeType_NODE_TYPE_DIRECT)
	victimCtx := e.user(t, victimTenant, "", principal.ScopeAll)
	const maxSamples = 100
	victims := make([]string, maxSamples)
	for i := range victims {
		victims[i] = e.create(t, victimCtx, victimProduct, fmt.Sprintf("victim-%04d", i)).GetDevice().GetName()
	}
	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	var mu sync.Mutex
	received := map[string]time.Time{}
	_, err = nc.Subscribe("dom.device.device.access_revoked", func(m *nats.Msg) {
		var ev eventv1.DomainEvent
		if proto.Unmarshal(m.Data, &ev) == nil {
			mu.Lock()
			received["devices/"+ev.GetAggregateId()] = time.Now()
			mu.Unlock()
		}
	})
	require.NoError(t, err)
	require.NoError(t, nc.Flush())

	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	task := e.startImport(t, ctx, product, importFile(validRows("m", 10000)...))
	sent := map[string]time.Time{}
	ticker := time.NewTicker(300 * time.Millisecond)
	var done *devicev1.DeviceImportTask
	for _, name := range victims {
		<-ticker.C
		_, err := e.devices.DisableDevice(victimCtx, &devicev1.DisableDeviceRequest{Name: name})
		require.NoError(t, err)
		sent[name] = time.Now()
		cur, err := e.imports.GetDeviceImportTask(ctx, &devicev1.GetDeviceImportTaskRequest{Name: task.GetName()})
		require.NoError(t, err)
		if cur.GetEndTime() != nil {
			done = cur
			break
		}
	}
	ticker.Stop()
	if done == nil {
		done = e.waitImport(t, ctx, task.GetName())
	}
	require.Equal(t, devicev1.DeviceImportTask_STATE_SUCCEEDED, done.GetState(), done.GetError().String())
	require.Equal(t, int32(10000), done.GetResult().GetCreatedCount())
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) >= len(sent)
	}, time.Minute, 50*time.Millisecond, "全部 access_revoked 已发布")
	require.Eventually(t, func() bool {
		return e.count(t, `SELECT count(*) FROM mq_outbox WHERE tenant_id = $1 AND published_at IS NULL`, tenant) == 0
	}, 2*time.Minute, 100*time.Millisecond, "导入产生的 outbox 记录全部发布")

	lat := make([]time.Duration, 0, len(sent))
	mu.Lock()
	for name, at := range sent {
		lat = append(lat, received[name].Sub(at))
	}
	mu.Unlock()
	slices.Sort(lat)
	var records int
	var seconds float64
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*), EXTRACT(EPOCH FROM max(published_at) -
min(published_at))::float8 FROM mq_outbox WHERE tenant_id = $1`, tenant).Scan(&records, &seconds))
	span := time.Duration(seconds * float64(time.Second))
	importDur := done.GetEndTime().AsTime().Sub(done.GetCreateTime().AsTime())
	t.Logf("导入 1 万行：创建到结束 %s（开始到结束 %s）", importDur,
		done.GetEndTime().AsTime().Sub(done.GetStartTime().AsTime()))
	t.Logf("relay：导入租户 %d 条 outbox 记录在 %s 内发布，约 %.0f 条/秒", records, span,
		float64(records)/max(span.Seconds(), 1e-3))
	t.Logf("导入期间 access_revoked 发布延迟（%d 个样本）：P50 %s，P99 %s，最大 %s", len(lat), lat[len(lat)/2],
		lat[len(lat)*99/100], lat[len(lat)-1])

	// 10 万行导出
	exportTenant := idgen.New()
	e.seedBulk(t, exportTenant, 100000)
	exportCtx := e.user(t, exportTenant, "", principal.ScopeAll)
	exp, err := e.exports.CreateDeviceExportTask(exportCtx, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{},
	})
	require.NoError(t, err)
	exp = e.waitExport(t, exportCtx, exp.GetName())
	require.Equal(t, devicev1.DeviceExportTask_STATE_SUCCEEDED, exp.GetState(), exp.GetError().String())
	require.Equal(t, int32(100000), exp.GetResult().GetRowCount())
	var parts int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT jsonb_array_length(checkpoint->'parts') FROM device_task
WHERE tenant_id = $1`, exportTenant).Scan(&parts))
	t.Logf("导出 10 万行：创建到结束 %s（开始到结束 %s），文件 %d 字节，%d 个分片",
		exp.GetEndTime().AsTime().Sub(exp.GetCreateTime().AsTime()),
		exp.GetEndTime().AsTime().Sub(exp.GetStartTime().AsTime()), exp.GetResult().GetFile().GetSizeBytes(), parts)
}
