package grpcx_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// statusWithInfo 构造带 ErrorInfo 的 status（模拟对端服务按平台约定返回的错误）。
func statusWithInfo(t *testing.T, c codes.Code, msg string, info *errdetails.ErrorInfo) error {
	t.Helper()
	st, err := status.New(c, msg).WithDetails(info)
	require.NoError(t, err)
	return st.Err()
}

func TestFromErrorLocalStatus(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		err     error
		code    errorx.Code
		reason  string
		message string
	}{
		{
			name: "本地超时", err: status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
			code: errorx.CodeDeadlineExceeded, reason: errorx.ReasonTimeout, message: "请求超时",
		},
		{
			name: "本地取消", err: status.Error(codes.Canceled, "context canceled"),
			code: errorx.CodeCanceled, reason: errorx.ReasonCanceled, message: "请求已取消",
		},
		{
			name: "其他类别使用平台默认消息",
			err: status.Error(codes.Unavailable,
				"connection error: desc = \"transport: Error while dialing: dial tcp 10.1.2.3:9000: connect: connection refused\""),
			code: errorx.CodeUnavailable, reason: "UNAVAILABLE", message: "服务暂不可用，请稍后重试",
		},
		{
			name: "本地限流", err: status.Error(codes.ResourceExhausted, "grpc: received message larger than max"),
			code: errorx.CodeResourceExhausted, reason: "RESOURCE_EXHAUSTED", message: "请求过多或超出限制，请稍后重试",
		},
		{
			name: "本地未实现", err: status.Error(codes.Unimplemented, "unknown service iot.x.v1.X"),
			code: errorx.CodeUnimplemented, reason: "UNIMPLEMENTED", message: "不支持的操作",
		},
		{
			name: "本地其他类别", err: status.Error(codes.Internal, "grpc: error unmarshalling response"),
			code: errorx.CodeInternal, reason: "INTERNAL", message: "请求处理失败",
		},
		{
			name: "对端超时保留 reason 与 domain",
			err: statusWithInfo(t, codes.DeadlineExceeded, "处理超时", &errdetails.ErrorInfo{
				Reason: "DEVICE_SHADOW_TIMEOUT", Domain: "device.iot", Metadata: map[string]string{"k": "v"},
			}),
			code: errorx.CodeDeadlineExceeded, reason: "DEVICE_SHADOW_TIMEOUT", message: "处理超时",
		},
		{
			name: "ErrorInfo 缺 reason 时取类别名",
			err:  statusWithInfo(t, codes.NotFound, "x", &errdetails.ErrorInfo{Domain: "iam.iot"}),
			code: errorx.CodeNotFound, reason: "NOT_FOUND", message: "x",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := grpcx.FromError(tt.err)
			assert.Equal(t, tt.code, got.Code())
			assert.Equal(t, tt.reason, got.Reason())
			assert.Equal(t, tt.message, got.Message())
			assert.ErrorIs(t, got, tt.err, "保留原始 status 作为底层原因")
			assert.NotContains(t, got.Message(), "10.1.2.3", "gRPC 原文中的内部地址不得进入消息")
		})
	}

	timeout := grpcx.FromError(status.Error(codes.DeadlineExceeded, "x"))
	assert.Empty(t, timeout.Domain(), "本地产生的错误不带来源域，由调用方目录本地化")
	remote := grpcx.FromError(statusWithInfo(t, codes.DeadlineExceeded, "处理超时", &errdetails.ErrorInfo{
		Reason: "DEVICE_SHADOW_TIMEOUT", Domain: "device.iot", Metadata: map[string]string{"k": "v"},
	}))
	assert.Equal(t, "device.iot", remote.Domain())
	assert.Equal(t, map[string]string{"k": "v"}, remote.Metadata())
}

func TestToStatusKeepsSourceDomain(t *testing.T) {
	t.Parallel()
	domainOf := func(st *status.Status) string {
		for _, d := range st.Details() {
			if info, ok := d.(*errdetails.ErrorInfo); ok {
				return info.GetDomain()
			}
		}
		return ""
	}
	local := grpcx.ToStatus(errorx.NotFound("X", "m"), "self.iot", nil, nil)
	assert.Equal(t, "self.iot", domainOf(local), "本进程的错误使用本服务的域")

	forwarded := grpcx.ToStatus(errorx.NotFound("X", "m").WithDomain("iam.iot"), "self.iot", nil, nil)
	assert.Equal(t, "iam.iot", domainOf(forwarded), "转发下游错误时保留来源域")

	ctxErr := grpcx.ToStatus(context.DeadlineExceeded, "self.iot", nil, nil)
	assert.Equal(t, codes.DeadlineExceeded, ctxErr.Code())
	assert.Equal(t, "self.iot", domainOf(ctxErr))
}
