//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// 冷柜、规则、托管订阅和分析共用同一物模型。整数用于状态区间，温度保留物理单位。
const p3Model = `{
  "schema": "starling.tsl/v1",
  "properties": [
    {"identifier":"seq","name":"序号","dataType":{"type":"long"},"accessMode":"r"},
    {"identifier":"temp","name":"温度","dataType":{"type":"double","specs":{"unit":"℃"}},"accessMode":"r"},
    {"identifier":"humidity","name":"湿度","dataType":{"type":"double","specs":{"unit":"%"}},"accessMode":"r"},
    {"identifier":"state","name":"运行状态","dataType":{"type":"int"},"accessMode":"r"},
    {"identifier":"label","name":"标签","dataType":{"type":"text","specs":{"maxLength":64}},"accessMode":"r"}
  ]
}`

func p3Product(t *testing.T, owner tenantAPI, debug bool) *sdkTestProduct {
	t.Helper()
	return sdkCustomProduct(t, owner, "冷柜", []byte(p3Model), false, &productv1.RuntimeConfig{
		OfflineDebounce: durationpb.New(time.Second), DebugEnabled: debug,
	})
}

func p3Connect(t *testing.T, product *sdkTestProduct, creator tenantAPI, name string) (*devicev1.Device, *device.Client) {
	t.Helper()
	// 让 A 的创建者实际取得 SELF 数据范围，另一台设备仍由管理员创建。
	s := *product
	s.owner = creator
	d, cfg := s.device(t, name)
	client, err := device.New(cfg)
	require.NoError(t, err)
	sdkRun(t, client)
	product.state(t, d, devicev1.Device_STATE_ONLINE)
	return d, client
}

func p3ID(t *testing.T, name string) string {
	t.Helper()
	require.Contains(t, name, "/")
	id := path.Base(name)
	_, err := idgen.Parse(id)
	require.NoError(t, err, "资源名应以 UUID 结尾")
	return id
}

func (p tenantAPI) p3User(t *testing.T) string {
	t.Helper()
	var account iamv1.Account
	p.call(t, http.MethodGet, "/api/v1/account", nil).decodePrivate(t, &account)
	return p3ID(t, account.GetUser().GetName())
}

// p3Await 只重读状态。写入和带外部副作用的动作不能靠重试掩盖第一次失败。
func (p tenantAPI) p3Await(t *testing.T, resource string, result proto.Message, ready func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*sdkWait)
	defer cancel()
	ticker := clock.Real().NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		step, stop := context.WithTimeout(ctx, probeTimeout)
		r, err := p.g.tryCall(step, http.MethodGet, "/api/v1/"+resource, nil, p.auth)
		stop()
		require.NoError(t, err)
		if r.status == http.StatusOK {
			require.NoError(t, protojson.Unmarshal([]byte(r.raw), result))
			if ready() {
				return
			}
		} else {
			require.Contains(t, []int{http.StatusServiceUnavailable, http.StatusTooManyRequests}, r.status, "%s 返回 %s", resource, r.body.Reason)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待 %s 超时，最后一次 HTTP %d，%s", resource, r.status, r.body.Reason)
		case <-ticker.C():
		}
	}
}

// p3At 按绝对时间发一批真实 MQTT 采样，网络应答的等待不累积到下一个采样间隔。
func p3At(t *testing.T, at time.Time) {
	t.Helper()
	wait := at.Sub(clock.Real().Now())
	if wait <= 0 {
		return
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-t.Context().Done():
		t.Fatal("已取消定时采样")
	}
}

func p3Report(t *testing.T, c *device.Client, at time.Time, properties device.Properties) string {
	t.Helper()
	ctx, finish := context.WithTimeout(t.Context(), sdkWait)
	defer finish()
	receipt, err := c.ReportProperties(ctx, properties, device.WithTimestamp(at))
	require.NoError(t, err)
	require.True(t, receipt.Committed)
	require.NotNil(t, receipt.Reply)
	require.NotEmpty(t, receipt.ID)
	require.Equal(t, receipt.ID, receipt.Reply.ID)
	require.EqualValues(t, http.StatusOK, receipt.Reply.Code)
	return receipt.ID
}

func (p tenantAPI) p3Hidden(t *testing.T, name, reason string) {
	t.Helper()
	r := p.call(t, http.MethodGet, "/api/v1/"+name, nil)
	require.Equal(t, http.StatusNotFound, r.status, name)
	require.Equal(t, reason, r.body.Reason, name)
	require.NotContains(t, strings.ToLower(r.body.Message), "etag")
}
