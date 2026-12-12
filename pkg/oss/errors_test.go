package oss

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// timeoutErr 是超时的 net.Error。
type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

func responseError(status int, err error) error {
	return &smithy.OperationError{ServiceID: "S3", OperationName: "GetObject", Err: &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}}, Err: err},
	}}
}

func TestMapError(t *testing.T) {
	t.Parallel()
	const secretURL = "http://s3:8333/iot-exports/tenant/device/uploads/secret-name.csv?X-Amz-Signature=abc"
	tests := []struct {
		name     string
		err      error
		code     errorx.Code
		notFound bool
	}{
		{
			name: "NoSuchKey", err: responseError(404, &smithy.GenericAPIError{Code: "NoSuchKey"}),
			code: errorx.CodeNotFound, notFound: true,
		},
		{
			name: "NoSuchUpload", err: responseError(404, &smithy.GenericAPIError{Code: "NoSuchUpload"}),
			code: errorx.CodeNotFound, notFound: true,
		},
		{name: "HEAD 404 无错误码", err: responseError(404, errors.New("not found")), code: errorx.CodeNotFound, notFound: true},
		{name: "NoSuchBucket", err: responseError(404, &smithy.GenericAPIError{Code: "NoSuchBucket"}), code: errorx.CodeInternal},
		{name: "412", err: responseError(412, errors.New("precondition")), code: errorx.CodeFailedPrecondition},
		{name: "429", err: responseError(429, errors.New("slow down")), code: errorx.CodeUnavailable},
		{name: "503", err: responseError(503, &smithy.GenericAPIError{Code: "SlowDown"}), code: errorx.CodeUnavailable},
		{name: "403", err: responseError(403, &smithy.GenericAPIError{Code: "AccessDenied"}), code: errorx.CodeInternal},
		{name: "调用方取消", err: fmt.Errorf("op: %w", context.Canceled), code: errorx.CodeCanceled},
		{name: "调用方截止时间", err: fmt.Errorf("op: %w", context.DeadlineExceeded), code: errorx.CodeUnavailable},
		{name: "单次请求超时", err: &url.Error{Op: "Get", URL: secretURL, Err: timeoutErr{}}, code: errorx.CodeUnavailable},
		{name: "连接失败", err: &smithyhttp.RequestSendError{Err: &url.Error{
			Op: "Put", URL: secretURL,
			Err: &net.OpError{Op: "dial", Err: errors.New("connection refused")},
		}}, code: errorx.CodeUnavailable},
		{name: "其他", err: errors.New("boom"), code: errorx.CodeInternal},
		{name: "本包错误原样返回", err: errorx.Internal("X", "y"), code: errorx.CodeInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := mapError(tt.err)
			assert.Equal(t, tt.code, errorx.CodeOf(got))
			assert.Equal(t, tt.notFound, errors.Is(got, ErrNotFound))
			assert.NotContains(t, got.Error(), "secret-name", "错误文本中的 URL 已脱敏")
			assert.NotContains(t, got.Error(), "X-Amz-Signature")
		})
	}
	require.NoError(t, mapError(nil))

	// HeadBucket 的 404（没有响应体与错误码）是 bucket 不存在，按 INTERNAL 返回
	got := mapHeadBucketError(responseError(404, &smithy.GenericAPIError{Code: "NotFound"}))
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(got))
	assert.NotErrorIs(t, got, ErrNotFound)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(mapHeadBucketError(responseError(503, errors.New("x")))))
	require.NoError(t, mapHeadBucketError(nil))

	// 原因链保留：errors.As 仍能取到原始错误
	var ue *url.Error
	require.ErrorAs(t, mapError(&url.Error{Op: "Get", URL: secretURL, Err: timeoutErr{}}), &ue)
	assert.Equal(t, secretURL, ue.URL)
}
