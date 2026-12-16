//go:build integration

package device

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// TestDeviceScenario 串起真实的 gRPC、JetStream、PG 与 S3，覆盖四种 durable 的处理结果。
func TestDeviceScenario(t *testing.T) {
	c := &catalog{tenant: idgen.New(), primary: idgen.New(), secondary: idgen.New()}
	conn, bus, token := c.startStack(t)
	ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, token)
	devices := devicev1.NewDeviceServiceClient(conn)
	reg := &devicev1.CreateDeviceRequest{Device: &devicev1.Device{
		Product: "products/" + c.primary.String(), DeviceName: "test-pump",
	}}
	created, err := devices.CreateDevice(ctx, reg)
	require.NoError(t, err)
	d := created.GetDevice()
	require.Equal(t, devicev1.Device_STATE_INACTIVE, d.GetState())
	read := &devicev1.GetDeviceRequest{Name: d.GetName()}
	id := uuid.MustParse(strings.TrimPrefix(d.GetName(), "devices/"))
	at := clock.Real().Now().UTC().Truncate(time.Millisecond)
	pub := mq.NewPublisher(bus, mq.PublisherOptions{Service: "processor"})
	_, err = pub.Publish(t.Context(), c.online(id, at))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		got, getErr := devices.GetDevice(ctx, read)
		return getErr == nil && got.GetState() == devicev1.Device_STATE_ONLINE &&
			got.GetActivateTime().AsTime().Equal(at) && got.GetEtag() == d.GetEtag()
	}, 30*time.Second, 50*time.Millisecond, "状态应合并到设备详情且不改变 etag")

	c.deleted.Store(true)
	pub = mq.NewPublisher(bus, mq.PublisherOptions{Service: "product"})
	_, err = pub.Publish(t.Context(), c.deletion(t, d.GetProductKey(), at))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, getErr := devices.GetDevice(ctx, read)
		return errorx.ReasonOf(getErr) == "DEVICE_NOT_FOUND"
	}, 30*time.Second, 50*time.Millisecond, "产品删除后清理竞态窗口内设备")
	_, err = devices.CreateDevice(ctx, reg)
	assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", errorx.ReasonOf(err), "旧缓存不能绕过产品墓碑")

	testTransfer(ctx, t, conn, "products/"+c.secondary.String())
}

func (c *catalog) online(id uuid.UUID, at time.Time) mq.Event {
	mid := idgen.New()
	return mq.Event{
		Subject: mq.EventSubject(mq.Partition(id, mq.DefaultPartitions), "status", c.tenant, c.primary),
		Type:    "iot.device.status.changed.v1", ID: mid, Tenant: c.tenant, Time: at,
		Payload: &eventv1.DeviceEvent{
			Mid: mid.String(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
			TenantId: c.tenant.String(), ProductId: c.primary.String(), DeviceId: id.String(),
			EventTime: timestamppb.New(at), ReceiveTime: timestamppb.New(at),
			Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
				State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, Epoch: 1,
				Reason: "connect", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
			}},
		},
	}
}

func (c *catalog) deletion(t *testing.T, key string, at time.Time) mq.Event {
	t.Helper()
	payload, err := anypb.New(&productv1.ProductDeletedPayload{ProductKey: key, DeleteTime: timestamppb.New(at)})
	require.NoError(t, err)
	id := idgen.New()
	return mq.Event{
		Subject: "dom.product.product.deleted", Type: "iot.product.product.deleted.v1",
		ID: id, Tenant: c.tenant, Time: at, Source: "/iot/product",
		Payload: &eventv1.DomainEvent{
			Id: id.String(), Type: "product.product.deleted", Source: "product", TenantId: c.tenant.String(),
			AggregateType: "product", AggregateId: c.primary.String(), AggregateVersion: 2, OccurTime: timestamppb.New(at),
			Payload: payload,
		},
	}
}

// testTransfer 在另一个仍存在的产品下验证上传、分步导入、过滤导出与下载。
func testTransfer(ctx context.Context, t *testing.T, conn *grpc.ClientConn, product string) {
	t.Helper()
	imports := devicev1.NewDeviceImportTaskServiceClient(conn)
	body := []byte("deviceName,tags\npump-010,region=sh\npump-011,region=bj\npump-010,region=bj\n")
	up, err := imports.GenerateDeviceImportUploadUrl(ctx, &devicev1.GenerateDeviceImportUploadUrlRequest{
		ContentLengthBytes: int64(len(body)),
	})
	require.NoError(t, err)
	transfer(ctx, t, http.MethodPut, up.GetUploadUrl(), up.GetHeaders(), body)
	imp, err := imports.CreateDeviceImportTask(ctx, &devicev1.CreateDeviceImportTaskRequest{
		DeviceImportTask: &devicev1.DeviceImportTask{Product: product, UploadId: up.GetUploadId()},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		v, getErr := imports.GetDeviceImportTask(ctx, &devicev1.GetDeviceImportTaskRequest{Name: imp.GetName()})
		return getErr == nil && v.GetState() == devicev1.DeviceImportTask_STATE_SUCCEEDED &&
			v.GetResult().GetCreatedCount() == 2 && v.GetResult().GetFailedCount() == 1
	}, 45*time.Second, 100*time.Millisecond, "导入结果")
	exports := devicev1.NewDeviceExportTaskServiceClient(conn)
	exp, err := exports.CreateDeviceExportTask(ctx, &devicev1.CreateDeviceExportTaskRequest{
		DeviceExportTask: &devicev1.DeviceExportTask{Filter: "tags.region=\"sh\""},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		v, getErr := exports.GetDeviceExportTask(ctx, &devicev1.GetDeviceExportTaskRequest{Name: exp.GetName()})
		return getErr == nil && v.GetState() == devicev1.DeviceExportTask_STATE_SUCCEEDED && v.GetResult().GetRowCount() == 1
	}, 45*time.Second, 100*time.Millisecond, "导出结果")
	link, err := exports.GenerateDeviceExportTaskDownloadUrl(ctx,
		&devicev1.GenerateDeviceExportTaskDownloadUrlRequest{Name: exp.GetName()})
	require.NoError(t, err)
	file := transfer(ctx, t, http.MethodGet, link.GetDownloadUrl(), nil, nil)
	assert.Contains(t, string(file), "pump-010")
	assert.NotContains(t, string(file), "pump-011")
	assert.NotContains(t, string(file), "deviceSecret")
}

func transfer(ctx context.Context, t *testing.T, method, signed string, headers map[string]string, payload []byte) []byte {
	t.Helper()
	require.True(t, strings.HasPrefix(signed, s3.Endpoint+"/iot-exports/"))
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, signed, bytes.NewReader(payload))
	require.True(t, err == nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	require.True(t, err == nil, "访问测试对象存储失败")
	defer func() { _ = res.Body.Close() }()
	require.Equal(t, http.StatusOK, res.StatusCode)
	file, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	require.NoError(t, err)
	return file
}
