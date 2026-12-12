package oss

import (
	"context"
	"errors"
	"net"
	"net/http"
	"regexp"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 可用 errors.Is 判断的错误类别；返回的错误总是 *errorx.Error，这些哨兵位于其原因链中。
var (
	// ErrNotFound 表示对象或分片上传不存在（NOT_FOUND）。
	ErrNotFound = errors.New("oss: 对象或分片上传不存在")
	// ErrTooLarge 表示对象超过调用方给出的读取上限（FAILED_PRECONDITION）。
	ErrTooLarge = errors.New("oss: 对象超过读取上限")
)

// S3 错误码中表示对象或分片上传不存在的取值。NoSuchBucket 不在其中：bucket 缺失是部署问题，按 INTERNAL 处理。
// HEAD 没有响应体，bucket 缺失时 SDK 同样给出 NotFound：HeadObject 无法区分，由就绪检查（mapHeadBucketError）暴露。
var notFoundCodes = map[string]bool{"NoSuchKey": true, "NotFound": true, "NoSuchUpload": true}

// mapError 把 SDK 错误映射为 errorx：
//
//   - 对象或分片上传不存在 → NOT_FOUND（原因链含 ErrNotFound）；
//   - 412 → FAILED_PRECONDITION；
//   - 5xx、429、网络错误、超时（含调用方 ctx 到期）→ UNAVAILABLE（设计第 13 节：S3 超时按 UNAVAILABLE 返回）；
//   - 调用方取消 → CANCELED；
//   - 其余（凭据、签名、请求不合法、bucket 不存在）→ INTERNAL。
//
// 原始错误中的请求 URL 含对象键，作为原因保留前先脱敏（LOG-50）。
func mapError(err error) error {
	if err == nil {
		return nil
	}
	var xe *errorx.Error
	if errors.As(err, &xe) {
		return err // 本包参数校验产生的错误
	}
	cause := redact(err)
	switch {
	case errors.Is(err, context.Canceled):
		return errorx.Canceled(errorx.ReasonCanceled, "对象存储请求已取消").WithCause(cause)
	case errors.Is(err, context.DeadlineExceeded) || isTimeout(err):
		return errorx.Unavailable(errorx.ReasonUnavailable, "对象存储请求超时").WithCause(cause)
	}
	// 没有得到响应时 SDK 同样包装为状态码 0 的 ResponseError，因此先于状态码判断
	if isSendError(err) {
		return errorx.Unavailable(errorx.ReasonUnavailable, "对象存储暂不可用").WithCause(cause)
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch code := apiErr.ErrorCode(); {
		case notFoundCodes[code]:
			return errorx.NotFound(errorx.ReasonNotFound, "对象不存在").WithCause(joinCause(ErrNotFound, cause))
		case code == "NoSuchBucket":
			return errorx.Internal(errorx.ReasonInternal, "bucket 不存在").WithCause(cause)
		}
	}
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return mapStatus(re.HTTPStatusCode(), cause)
	}
	return errorx.Internal(errorx.ReasonInternal, "对象存储请求失败").WithCause(cause)
}

// mapHeadBucketError 映射 HeadBucket 的错误：它的 NOT_FOUND 只可能是 bucket 不存在，按 INTERNAL 返回。
func mapHeadBucketError(err error) error {
	mapped := mapError(err)
	if errors.Is(mapped, ErrNotFound) {
		return errorx.Internal(errorx.ReasonInternal, "bucket 不存在").WithCause(redact(err))
	}
	return mapped
}

// mapStatus 按 HTTP 状态码映射没有可识别错误码的响应。
func mapStatus(status int, cause error) error {
	switch {
	case status == http.StatusNotFound:
		return errorx.NotFound(errorx.ReasonNotFound, "对象不存在").WithCause(joinCause(ErrNotFound, cause))
	case status == http.StatusPreconditionFailed:
		return errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "对象存储前置条件不满足").WithCause(cause)
	case status == http.StatusTooManyRequests || status >= http.StatusInternalServerError:
		return errorx.Unavailable(errorx.ReasonUnavailable, "对象存储暂不可用").WithCause(cause)
	default:
		return errorx.Internal(errorx.ReasonInternal, "对象存储请求失败").WithCause(cause)
	}
}

// isTimeout 判断是否为网络超时（含 http.Client 的单次请求超时）。
func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// isSendError 判断请求是否没有得到响应（连接失败等）。
func isSendError(err error) bool {
	var se *smithyhttp.RequestSendError
	if errors.As(err, &se) {
		return true
	}
	var oe *net.OpError
	return errors.As(err, &oe)
}

// joinCause 让 errors.Is 能匹配哨兵 sentinel，同时保留原始原因。
func joinCause(sentinel, cause error) error {
	return &causeError{text: sentinel.Error() + ": " + cause.Error(), errs: []error{sentinel, cause}}
}

// urlPattern 匹配错误文本中的 http(s) URL（url.Error 会带上含对象键与签名参数的完整请求地址）。
var urlPattern = regexp.MustCompile(`https?://[^\s"]+`)

// redact 返回文本中 URL 已脱敏、原因链不变的错误。
func redact(err error) error {
	return &causeError{text: urlPattern.ReplaceAllString(err.Error(), "[REDACTED-URL]"), errs: []error{err}}
}

// causeError 以给定文本代替原错误的 Error()，Unwrap 保留原因链供 errors.Is / errors.As 使用。
type causeError struct {
	text string
	errs []error
}

func (e *causeError) Error() string   { return e.text }
func (e *causeError) Unwrap() []error { return e.errs }
