package httpx

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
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

// ErrorWriter 负责把错误写为统一的 JSON 响应。
type ErrorWriter struct {
	// Catalog 为错误消息多语言目录，可为 nil。
	Catalog *errorx.Catalog
	// Domain 为 ErrorInfo.domain。
	Domain string
}

// Write 写出错误响应：内部错误隐藏细节，消息按请求语言本地化。HTTP 状态码由错误类别决定。
func (ew ErrorWriter) Write(w http.ResponseWriter, r *http.Request, err error) {
	ew.WriteStatus(w, r, 0, err)
}

// WriteStatus 与 Write 相同，但当 status 非 0 时使用指定的 HTTP 状态码
// （用于 405 等没有对应错误类别的协议层错误）。
func (ew ErrorWriter) WriteStatus(w http.ResponseWriter, r *http.Request, status int, err error) {
	e := errorx.From(err)
	if e == nil {
		e = errorx.Internal(errorx.ReasonInternal, "服务内部错误")
	}
	display := e
	switch e.Code() {
	case errorx.CodeInternal, errorx.CodeUnknown, errorx.CodeDataLoss:
		display = errorx.Internal(errorx.ReasonInternal, "服务内部错误，请稍后重试")
	default:
	}
	msg := display.Message()
	if ew.Catalog != nil {
		langs := errorx.ParseAcceptLanguage(r.Header.Get("Accept-Language"), grpcx.SupportedLanguages...)
		if len(langs) == 0 {
			langs = []string{errorx.LangZhCN}
		}
		msg = ew.Catalog.Localize(display, langs...)
	}
	if status == 0 {
		status = e.Code().HTTPStatus()
	}
	body := ErrorBody{
		Code:      status,
		Reason:    e.Reason(),
		Message:   msg,
		RequestID: RequestIDFrom(r.Context()),
		Details:   details(e, ew.Domain),
	}
	WriteJSON(w, body.Code, body)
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
