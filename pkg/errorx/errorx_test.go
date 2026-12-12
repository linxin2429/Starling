package errorx_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
)

var errDeviceNotFound = errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在")

func TestErrorBasics(t *testing.T) {
	t.Parallel()
	e := errorx.Newf(errorx.CodeInvalidArgument, "BAD_NAME", "名称 %q 非法", "x")
	assert.Equal(t, errorx.CodeInvalidArgument, e.Code())
	assert.Equal(t, "BAD_NAME", e.Reason())
	assert.Equal(t, `名称 "x" 非法`, e.Message())
	assert.Nil(t, e.Cause())
	assert.Equal(t, `BAD_NAME: 名称 "x" 非法`, e.Error())

	noMsg := errorx.New(errorx.CodeInternal, "ONLY_REASON", "")
	assert.Equal(t, "ONLY_REASON", noMsg.Error())
}

func TestWithMethodsAreCopyOnWrite(t *testing.T) {
	t.Parallel()
	e := errDeviceNotFound.WithMetadata("device_id", "d1", "dangling")
	assert.Equal(t, map[string]string{"device_id": "d1"}, e.Metadata())
	assert.Empty(t, errDeviceNotFound.Metadata(), "哨兵错误不得被修改")

	e2 := e.WithMetadata("tenant_id", "t1")
	assert.Len(t, e2.Metadata(), 2)
	assert.Len(t, e.Metadata(), 1)

	md := e2.Metadata()
	md["x"] = "y"
	assert.NotContains(t, e2.Metadata(), "x", "Metadata 应返回副本")

	m := e.WithMessage("新消息").WithMessagef("第 %d 个", 2)
	assert.Equal(t, "第 2 个", m.Message())
	assert.Equal(t, "设备不存在", e.Message())
}

func TestCauseAndIs(t *testing.T) {
	t.Parallel()
	root := errors.New("connection refused")
	e := errDeviceNotFound.WithCause(root).WithMetadata("device_id", "d1")

	assert.ErrorIs(t, e, root, "应能通过 errors.Is 找到底层原因")
	assert.ErrorIs(t, e, errDeviceNotFound, "按 Reason 匹配哨兵错误")
	assert.Equal(t, root, errors.Unwrap(e))
	assert.Contains(t, e.Error(), "connection refused")

	wrapped := fmt.Errorf("查询设备: %w", e)
	assert.ErrorIs(t, wrapped, errDeviceNotFound)
	assert.NotErrorIs(t, wrapped, errorx.NotFound("PRODUCT_NOT_FOUND", ""))
	assert.False(t, e.Is(errors.New("plain")))
	var nilErr *errorx.Error
	assert.False(t, e.Is(nilErr))
}

func TestDomain(t *testing.T) {
	t.Parallel()
	assert.Empty(t, errDeviceNotFound.Domain(), "本进程产生的错误没有来源域")
	e := errDeviceNotFound.WithDomain("device.iot").WithMetadata("device_id", "d1")
	assert.Equal(t, "device.iot", e.Domain())
	assert.Empty(t, errDeviceNotFound.Domain(), "哨兵错误不得被修改")
	assert.ErrorIs(t, e, errDeviceNotFound, "来源域不参与 errors.Is 判定")
	assert.Equal(t, "device.iot", e.WithCause(errors.New("x")).Domain(), "副本保留来源域")
}

func TestFrom(t *testing.T) {
	t.Parallel()
	assert.Nil(t, errorx.From(nil))

	e := errorx.From(fmt.Errorf("包装: %w", errDeviceNotFound))
	assert.Equal(t, "DEVICE_NOT_FOUND", e.Reason())

	tests := []struct {
		name   string
		err    error
		code   errorx.Code
		reason string
	}{
		{"取消", context.Canceled, errorx.CodeCanceled, errorx.ReasonCanceled},
		{"超时", fmt.Errorf("x: %w", context.DeadlineExceeded), errorx.CodeDeadlineExceeded, errorx.ReasonTimeout},
		{"普通错误", errors.New("boom"), errorx.CodeInternal, errorx.ReasonInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := errorx.From(tt.err)
			assert.Equal(t, tt.code, got.Code())
			assert.Equal(t, tt.reason, got.Reason())
			assert.ErrorIs(t, got, tt.err)
		})
	}
}

func TestCodeAndReasonHelpers(t *testing.T) {
	t.Parallel()
	assert.Equal(t, errorx.CodeOK, errorx.CodeOf(nil))
	assert.Empty(t, errorx.ReasonOf(nil))
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(errDeviceNotFound))
	assert.True(t, errorx.IsCode(errDeviceNotFound, errorx.CodeNotFound))
	assert.False(t, errorx.IsCode(nil, errorx.CodeOK))
	assert.True(t, errorx.IsReason(errDeviceNotFound, "DEVICE_NOT_FOUND"))
	assert.False(t, errorx.IsReason(nil, "DEVICE_NOT_FOUND"))
}

func TestConstructors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		fn   func(string, string) *errorx.Error
		code errorx.Code
		http int
	}{
		{errorx.InvalidArgument, errorx.CodeInvalidArgument, http.StatusBadRequest},
		{errorx.FailedPrecondition, errorx.CodeFailedPrecondition, http.StatusBadRequest},
		{errorx.OutOfRange, errorx.CodeOutOfRange, http.StatusBadRequest},
		{errorx.Unauthenticated, errorx.CodeUnauthenticated, http.StatusUnauthorized},
		{errorx.PermissionDenied, errorx.CodePermissionDenied, http.StatusForbidden},
		{errorx.NotFound, errorx.CodeNotFound, http.StatusNotFound},
		{errorx.AlreadyExists, errorx.CodeAlreadyExists, http.StatusConflict},
		{errorx.Aborted, errorx.CodeAborted, http.StatusConflict},
		{errorx.ResourceExhausted, errorx.CodeResourceExhausted, http.StatusTooManyRequests},
		{errorx.Canceled, errorx.CodeCanceled, 499},
		{errorx.Internal, errorx.CodeInternal, http.StatusInternalServerError},
		{errorx.DataLoss, errorx.CodeDataLoss, http.StatusInternalServerError},
		{errorx.Unimplemented, errorx.CodeUnimplemented, http.StatusNotImplemented},
		{errorx.Unavailable, errorx.CodeUnavailable, http.StatusServiceUnavailable},
		{errorx.DeadlineExceeded, errorx.CodeDeadlineExceeded, http.StatusGatewayTimeout},
	}
	for _, tt := range tests {
		e := tt.fn("R", "m")
		assert.Equal(t, tt.code, e.Code(), tt.code.String())
		assert.Equal(t, tt.http, e.Code().HTTPStatus(), tt.code.String())
	}
}

func TestInvalidField(t *testing.T) {
	t.Parallel()
	e := errorx.InvalidField("filter", "不支持按字段 x 过滤")
	assert.Equal(t, errorx.CodeInvalidArgument, e.Code())
	assert.Equal(t, errorx.ReasonInvalidArgument, e.Reason())
	assert.Equal(t, "请求参数校验失败", e.Message())
	assert.Equal(t, map[string]string{"field.filter": "不支持按字段 x 过滤"}, e.Metadata())
}

func TestCodeStringHTTPAndRetry(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "OK", errorx.CodeOK.String())
	assert.Equal(t, "CANCELLED", errorx.CodeCanceled.String()) //nolint:misspell // google.rpc.Code 官方枚举名
	assert.Equal(t, "UNKNOWN", errorx.Code(99).String())
	assert.Equal(t, http.StatusOK, errorx.CodeOK.HTTPStatus())
	assert.Equal(t, http.StatusInternalServerError, errorx.CodeUnknown.HTTPStatus())
	assert.Equal(t, http.StatusInternalServerError, errorx.Code(99).HTTPStatus())

	for _, c := range []errorx.Code{
		errorx.CodeUnavailable, errorx.CodeDeadlineExceeded,
		errorx.CodeResourceExhausted, errorx.CodeAborted,
	} {
		assert.True(t, c.Retryable(), c.String())
	}
	assert.False(t, errorx.CodeInvalidArgument.Retryable())
}

func TestCatalog(t *testing.T) {
	t.Parallel()
	c := errorx.NewCatalog()
	c.Register(errorx.LangZhCN, map[string]string{"DEVICE_NOT_FOUND": "设备 {device_id} 不存在"})
	c.Register(errorx.LangEnUS, map[string]string{"DEVICE_NOT_FOUND": "device {device_id} not found"})
	c.Register(errorx.LangEnUS, map[string]string{"PLAIN": "plain message"})
	assert.Equal(t, []string{errorx.LangEnUS, errorx.LangZhCN}, c.Languages())

	e := errDeviceNotFound.WithMetadata("device_id", "d1")
	assert.Equal(t, "device d1 not found", c.Localize(e, errorx.LangEnUS, errorx.LangZhCN))
	assert.Equal(t, "设备 d1 不存在", c.Localize(e, "fr-FR", errorx.LangZhCN))
	assert.Equal(t, "设备不存在", c.Localize(e, "fr-FR"), "未注册语言回退默认消息")
	assert.Equal(t, "plain message", c.Localize(errorx.Internal("PLAIN", "x"), errorx.LangEnUS))
	assert.Equal(t, "device {device_id} not found", c.Localize(errDeviceNotFound, errorx.LangEnUS), "无元数据时保留占位符")
	assert.Empty(t, c.Localize(nil, errorx.LangEnUS))
}

func TestParseAcceptLanguage(t *testing.T) {
	t.Parallel()
	supported := []string{errorx.LangZhCN, errorx.LangEnUS}
	tests := []struct {
		header string
		want   []string
	}{
		{"zh-CN,zh;q=0.9,en;q=0.8", []string{errorx.LangZhCN, errorx.LangEnUS}},
		{"en-GB;q=0.9, zh;q=0.5", []string{errorx.LangEnUS, errorx.LangZhCN}},
		{"fr-FR", nil},
		{"", nil},
		{"en;q=0, zh-TW", []string{errorx.LangZhCN}},
		{"zh-cn;q=abc", []string{errorx.LangZhCN}},
	}
	for _, tt := range tests {
		got := errorx.ParseAcceptLanguage(tt.header, supported...)
		require.Equal(t, tt.want, got, tt.header)
	}
}

type fakeReason struct{}

func (fakeReason) Reason() string { return "DEVICE_DISABLED" }
func (fakeReason) Code() int32    { return int32(errorx.CodeFailedPrecondition) }

func TestFromReason(t *testing.T) {
	t.Parallel()
	e := errorx.FromReason(fakeReason{}, "设备已禁用")
	assert.Equal(t, errorx.CodeFailedPrecondition, e.Code())
	assert.Equal(t, "DEVICE_DISABLED", e.Reason())
	assert.True(t, errorx.IsReasonOf(fmt.Errorf("x: %w", e), fakeReason{}))
	assert.False(t, errorx.IsReasonOf(errDeviceNotFound, fakeReason{}))
}
