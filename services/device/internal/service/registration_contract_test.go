package service

import (
	"slices"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// TestRegistrationIdentityValidation 固定签名的转交格式和由 connector 核实的来源。
func TestRegistrationIdentityValidation(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		set  func(*devicev1.AuthorizeDeviceRegistrationRequest)
	}{
		{"产品名", func(r *devicev1.AuthorizeDeviceRegistrationRequest) { r.ProductKey = "invalid.key" }},
		{"设备名", func(r *devicev1.AuthorizeDeviceRegistrationRequest) { r.DeviceName = "invalid.name" }},
		{"时间格式", func(r *devicev1.AuthorizeDeviceRegistrationRequest) { r.ExpireTime = "1e8" }},
		{"随机串", func(r *devicev1.AuthorizeDeviceRegistrationRequest) { r.Nonce = "tooShort!" }},
		{"签名", func(r *devicev1.AuthorizeDeviceRegistrationRequest) { r.Signature = strings.Repeat("A", 64) }},
		{"来源地址", func(r *devicev1.AuthorizeDeviceRegistrationRequest) { r.SourceIp = "unknown" }},
		{"缺少通道", func(r *devicev1.AuthorizeDeviceRegistrationRequest) { r.Channel = 0 }},
		{"未知通道", func(r *devicev1.AuthorizeDeviceRegistrationRequest) { r.Channel = 99 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := &devicev1.AuthorizeDeviceRegistrationRequest{
				ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0002", ExpireTime: "001893456000",
				Nonce: "012345_-", Signature: strings.Repeat("a", 64), SourceIp: "2001:db8::1",
				Channel: devicev1.RegistrationChannel_REGISTRATION_CHANNEL_MQTT,
			}
			require.NoError(t, v.Validate(req))
			tc.set(req)
			require.ErrorAs(t, v.Validate(req), new(*protovalidate.ValidationError))
		})
	}
}

func TestRegistrationRequestValidation(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	req := &devicev1.RegisterDeviceRequest{
		TenantId: idgen.New().String(), ProductId: idgen.New().String(), DeviceName: "dev-0002",
		SourceIp: "192.0.2.1", Channel: devicev1.RegistrationChannel_REGISTRATION_CHANNEL_HTTPS,
	}
	require.NoError(t, v.Validate(req))
	req.RequestId = "invalid"
	require.ErrorAs(t, v.Validate(req), new(*protovalidate.ValidationError))

	jitp := &devicev1.ProvisionDeviceRequest{
		TenantId: req.GetTenantId(), ProductId: req.GetProductId(), DeviceName: req.GetDeviceName(),
		TenantCaId: idgen.New().String(), SourceIp: req.GetSourceIp(),
	}
	require.NoError(t, v.Validate(jitp))
	jitp.TenantCaId = ""
	require.ErrorAs(t, v.Validate(jitp), new(*protovalidate.ValidationError))

	batch := &devicev1.BatchGetDeviceStatusRequest{TenantId: req.GetTenantId()}
	require.ErrorAs(t, v.Validate(batch), new(*protovalidate.ValidationError))
	batch.DeviceIds = slices.Repeat([]string{idgen.New().String()}, 500)
	require.NoError(t, v.Validate(batch))
	batch.DeviceIds = append(batch.DeviceIds, idgen.New().String())
	require.ErrorAs(t, v.Validate(batch), new(*protovalidate.ValidationError))
}
