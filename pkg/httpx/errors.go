package httpx

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// 错误响应相关的 metadata 键与访问日志字段。
const (
	// MetadataRetryAfterMs 为建议的重试等待毫秒数（RESOURCE_EXHAUSTED、UNAVAILABLE），输出为 Retry-After 头。
	MetadataRetryAfterMs = "retry_after_ms"
	// MetadataRetryAfterSeconds 为建议的重试等待秒数，与 MetadataRetryAfterMs 二选一。
	MetadataRetryAfterSeconds = "retry_after_seconds"
	// MetadataLimitBytes 为请求体大小上限（REQUEST_BODY_TOO_LARGE）。
	MetadataLimitBytes = "limit_bytes"
	// LogKeyErrorReason 是 ErrorWriter 写入访问日志的错误原因字段。
	LogKeyErrorReason = "error_reason"
)

// ErrorBody 是平台统一的 HTTP 错误响应体（AIP-193 的 JSON 表达）。
type ErrorBody struct {
	// Code 为 HTTP 状态码。
	Code int `json:"code"`
	// Reason 为全局唯一的错误原因（UPPER_SNAKE）。
	Reason string `json:"reason"`
	// Message 为按 Accept-Language 本地化的消息。
	Message string `json:"message"`
	// RequestID 为请求 ID，便于排障。
	RequestID string `json:"requestId,omitempty"`
	// Details 为结构化详情：ErrorInfo（metadata）与 BadRequest（字段违例）。
	Details []any `json:"details,omitempty"`
}

// ErrorInfoDetail 对应 google.rpc.ErrorInfo。
type ErrorInfoDetail struct {
	Type     string            `json:"@type"`
	Reason   string            `json:"reason"`
	Domain   string            `json:"domain,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// FieldViolation 是单个字段的校验错误。
type FieldViolation struct {
	Field       string `json:"field"`
	Description string `json:"description"`
}

// BadRequestDetail 对应 google.rpc.BadRequest。
type BadRequestDetail struct {
	Type            string           `json:"@type"`
	FieldViolations []FieldViolation `json:"fieldViolations"`
}

// fixedStatus 是「reason → 固定 HTTP 状态」表：遍历 iot.common.v1.CommonErrorReason 的枚举描述符，
// 取标注了 (iot.common.v1.http_status) 的值（HTTP 入口产生、没有对应 gRPC 状态码的传输类 reason，ERR-07）。
// 与错误码文档生成器读取同一个注解，因此 reason 与状态码只有 proto 一个事实来源。包初始化后只读。
var fixedStatus = fixedStatusTable(commonv1.CommonErrorReason(0).Descriptor())

func fixedStatusTable(ed protoreflect.EnumDescriptor) map[string]int {
	out := map[string]int{}
	values := ed.Values()
	for i := range values.Len() {
		v := values.Get(i)
		s, _ := proto.GetExtension(v.Options(), commonv1.E_HttpStatus).(int32)
		if s == 0 {
			continue
		}
		out[commonv1.CommonErrorReason(v.Number()).Reason()] = int(s)
	}
	return out
}

// ErrorWriter 负责把错误写为统一的 JSON 响应。
type ErrorWriter struct {
	// Catalog 为错误消息多语言目录，可为 nil。
	Catalog *errorx.Catalog
	// Domain 为本入口的 ErrorInfo.domain；错误自带来源域（如后端返回的错误）时使用来源域。
	Domain string
}

// Write 写出错误响应，HTTP 状态码见 WriteStatus。
func (ew ErrorWriter) Write(w http.ResponseWriter, r *http.Request, err error) {
	ew.WriteStatus(w, r, 0, err)
}

// WriteStatus 写出错误响应；status 非 0 时使用指定的 HTTP 状态码。
//
//   - 本请求的请求体已超过 BodyLimit 的上限时，错误一律改写为 REQUEST_BODY_TOO_LARGE（metadata limit_bytes）；
//   - status 为 0 时：本入口产生的错误（没有来源域，或来源域等于 Domain）若 reason 标注了 http_status，
//     使用标注的状态码（如 METHOD_NOT_ALLOWED → 405、REQUEST_BODY_TOO_LARGE → 413），否则按错误类别映射；
//   - 内部错误隐藏细节；没有来源域的错误按 Accept-Language 本地化，带来源域的错误保留后端已本地化的消息；
//   - RESOURCE_EXHAUSTED、UNAVAILABLE 带 retry_after_ms / retry_after_seconds 时输出 Retry-After（秒，向上取整）；
//   - error_reason 写入访问日志（AddLogAttrs）。
func (ew ErrorWriter) WriteStatus(w http.ResponseWriter, r *http.Request, status int, err error) {
	e := errorx.From(err)
	if e == nil {
		e = errorx.Internal(errorx.ReasonInternal, "服务内部错误")
	}
	if limit, exceeded := BodyTooLarge(r.Context()); exceeded && status == 0 {
		e = errorx.InvalidArgument(errorx.ReasonRequestBodyTooLarge, "请求体超过大小上限").
			WithMetadata(MetadataLimitBytes, strconv.FormatInt(limit, 10)).WithCause(err)
	}
	AddLogAttrs(r.Context(), slog.String(LogKeyErrorReason, e.Reason()))
	display := e
	switch e.Code() {
	case errorx.CodeInternal, errorx.CodeUnknown, errorx.CodeDataLoss:
		display = errorx.Internal(errorx.ReasonInternal, "服务内部错误，请稍后重试")
	default:
	}
	msg := display.Message()
	if ew.Catalog != nil && display.Domain() == "" {
		langs := errorx.ParseAcceptLanguage(r.Header.Get("Accept-Language"), grpcx.SupportedLanguages...)
		if len(langs) == 0 {
			langs = []string{errorx.LangZhCN}
		}
		msg = ew.Catalog.Localize(display, langs...)
	}
	if status == 0 {
		status = ew.status(e)
	}
	domain := e.Domain()
	if domain == "" {
		domain = ew.Domain
	}
	if secs, ok := retryAfter(e); ok {
		w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))
	}
	body := ErrorBody{
		Code:      status,
		Reason:    e.Reason(),
		Message:   msg,
		RequestID: RequestIDFrom(r.Context()),
		Details:   details(e, domain),
	}
	WriteJSON(w, body.Code, body)
}

// status 返回错误的 HTTP 状态码：本入口产生的错误按 http_status 标注，其余按错误类别。
func (ew ErrorWriter) status(e *errorx.Error) int {
	if s, ok := fixedStatus[e.Reason()]; ok && (e.Domain() == "" || e.Domain() == ew.Domain) {
		return s
	}
	return e.Code().HTTPStatus()
}

// retryAfter 返回 Retry-After 的秒数（至少 1）：只用于 RESOURCE_EXHAUSTED 与 UNAVAILABLE，
// 取 metadata 中的 retry_after_ms（向上取整到秒）或 retry_after_seconds；缺失或非法时不输出。
func retryAfter(e *errorx.Error) (int64, bool) {
	if c := e.Code(); c != errorx.CodeResourceExhausted && c != errorx.CodeUnavailable {
		return 0, false
	}
	md := e.Metadata()
	if v, ok := md[MetadataRetryAfterMs]; ok {
		if ms, err := strconv.ParseInt(v, 10, 64); err == nil && ms >= 0 {
			return max((ms+999)/1000, 1), true
		}
	}
	if v, ok := md[MetadataRetryAfterSeconds]; ok {
		if s, err := strconv.ParseInt(v, 10, 64); err == nil && s >= 0 {
			return max(s, 1), true
		}
	}
	return 0, false
}

func details(e *errorx.Error, domain string) []any {
	md := e.Metadata()
	plain := map[string]string{}
	var violations []FieldViolation
	for k, v := range md {
		if field, ok := strings.CutPrefix(k, grpcx.FieldViolationPrefix); ok {
			violations = append(violations, FieldViolation{Field: field, Description: v})
			continue
		}
		plain[k] = v
	}
	out := []any{ErrorInfoDetail{
		Type: "type.googleapis.com/google.rpc.ErrorInfo", Reason: e.Reason(), Domain: domain, Metadata: plain,
	}}
	if len(violations) > 0 {
		sort.Slice(violations, func(i, j int) bool { return violations[i].Field < violations[j].Field })
		out = append(out, BadRequestDetail{
			Type:            "type.googleapis.com/google.rpc.BadRequest",
			FieldViolations: violations,
		})
	}
	return out
}

// WriteJSON 以 JSON 写出响应。
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // 连接已断开时写失败无需处理
}
