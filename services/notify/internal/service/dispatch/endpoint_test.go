package dispatch

import (
	"bytes"
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/conf"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func TestEndpointWire(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind  biz.Channel
		value *v1.DispatchEndpoint
	}{
		{biz.SMTP, &v1.DispatchEndpoint{Protocol: &v1.DispatchEndpoint_Smtp{Smtp: &v1.SmtpEndpoint{
			Host: "smtp.example.org", Sender: "a@example.org", Username: "a", Password: uuid.NewV4().String(),
		}}}},
		{biz.AliSMS, &v1.DispatchEndpoint{Protocol: &v1.DispatchEndpoint_Aliyun{Aliyun: &v1.AliyunEndpoint{
			AccountId: "unit", AccessKeyId: "unit", AccessKeySecret: uuid.NewV4().String(), SignName: "提醒",
		}}}},
		{biz.TencentSMS, &v1.DispatchEndpoint{Protocol: &v1.DispatchEndpoint_Tencent{Tencent: &v1.TencentEndpoint{
			SdkAppId: "123", SecretId: "unit", SecretKey: uuid.NewV4().String(), SignName: "提醒", Region: "ap-shanghai",
		}}}},
		{biz.DingTalk, &v1.DispatchEndpoint{Protocol: &v1.DispatchEndpoint_Robot{Robot: &v1.RobotEndpoint{
			Token: "unit", SigningKey: uuid.NewV4().String(),
		}}}},
		{biz.Webhook, &v1.DispatchEndpoint{Protocol: &v1.DispatchEndpoint_Webhook{Webhook: &v1.WebhookEndpoint{
			Url: "https://api.example.org/hook", SigningKey: bytes.Repeat([]byte{1}, 32),
			QueryUrl: "https://api.example.org/check", ReceiptKey: bytes.Repeat([]byte{2}, 32),
		}}}},
	} {
		e, err := Endpoint(protoChannel(tc.kind), tc.value)
		require.NoError(t, err)
		require.NoError(t, e.Validate(tc.kind))
		if tc.kind == biz.Webhook {
			tc.value.GetWebhook().ReceiptKey[0] = 0
			require.Equal(t, byte(2), e.ReceiptKey[0])
		}
		_, err = Endpoint(0, tc.value)
		require.Error(t, err)
	}
	_, err := Endpoint(0, nil)
	require.Error(t, err)
	_, err = Endpoint(protoChannel(biz.Webhook), &v1.DispatchEndpoint{
		Protocol: &v1.DispatchEndpoint_Webhook{Webhook: &v1.WebhookEndpoint{
			Url: "https://api.localhost/hook", SigningKey: bytes.Repeat([]byte{1}, 32),
		}},
	})
	require.Error(t, err)
}

func TestControlOnly(t *testing.T) {
	t.Parallel()
	m := newMock()
	x := &submit{clk: m.clk}
	client := direct{server: NewServer(m)}
	_, err := NewWorker(conf.EgressConfig{}, client, x, m.clk, testGate(t))
	require.Error(t, err)
	_, err = NewWorker(enabled(), client, nil, m.clk, testGate(t))
	require.Error(t, err)
	w, err := NewWorker(conf.DefaultEgressConfig(), client, x, m.clk, testGate(t))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	require.Eventually(t, func() bool { return w.Check(ctx) == nil }, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	require.Zero(t, x.observations)
	require.Zero(t, m.claims)
	require.Error(t, w.runOne(ctx, m.offer))
}
