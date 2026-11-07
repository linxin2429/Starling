// Package log 基于 log/slog 提供平台统一的结构化日志。
//
// 约定（详见 docs/standards/logging.md）：
//
//   - 生产环境输出 JSON 到 stdout，由 OpenTelemetry Collector 采集写入 Loki；
//   - 每条日志自动携带 service / version / env 等固定字段；
//   - 通过 context 自动注入 trace_id / span_id，以及请求级字段（request_id、tenant_id 等）；
//   - 错误只在边界（handler / consumer）记录一次，使用 log.Err(err) 统一输出错误字段；
//   - 敏感信息使用 Secret 类型或 Mask 函数脱敏。
package log

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel/trace"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// 固定字段名。
const (
	KeyService   = "service"
	KeyVersion   = "version"
	KeyEnv       = "env"
	KeyInstance  = "instance"
	KeyTraceID   = "trace_id"
	KeySpanID    = "span_id"
	KeyRequestID = "request_id"
	KeyTenantID  = "tenant_id"
	KeyUserID    = "user_id"
	KeyDeviceID  = "device_id"
	KeyError     = "error"
	KeyReason    = "error_reason"
)

// Config 是日志配置。
type Config struct {
	// Level 为最低输出级别：debug | info | warn | error，默认 info。
	Level string `koanf:"level"`
	// Format 为输出格式：json（默认）| text（仅本地调试）。
	Format string `koanf:"format"`
	// AddSource 为 true 时输出调用位置。
	AddSource bool `koanf:"add_source"`
}

// Validate 校验配置。
func (c Config) Validate() error {
	if _, err := ParseLevel(c.Level); err != nil {
		return err
	}
	switch strings.ToLower(c.Format) {
	case "", "json", "text":
		return nil
	default:
		return fmt.Errorf("log: 不支持的日志格式 %q", c.Format)
	}
}

// ParseLevel 解析日志级别，空字符串视为 info。
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("log: 未知的日志级别 %q", s)
	}
}

// New 创建日志器，返回可在运行期动态调整的级别变量。
// base 为附加到每条日志的固定字段（通常为 service / version / env / instance）。
func New(cfg Config, w io.Writer, base ...slog.Attr) (*slog.Logger, *slog.LevelVar, error) {
	if err := cfg.Validate(); err != nil {
		return nil, nil, err
	}
	lvl, _ := ParseLevel(cfg.Level) // 已校验
	levelVar := new(slog.LevelVar)
	levelVar.Set(lvl)
	opts := &slog.HandlerOptions{AddSource: cfg.AddSource, Level: levelVar}
	var h slog.Handler
	if strings.EqualFold(cfg.Format, "text") {
		h = slog.NewTextHandler(w, opts)
	} else {
		h = slog.NewJSONHandler(w, opts)
	}
	h = &contextHandler{next: h.WithAttrs(base)}
	return slog.New(h), levelVar, nil
}

// contextHandler 从 context 中提取追踪信息与请求级字段，并保证这些字段始终位于日志顶层，
// 不受 WithGroup 影响（Loki 依赖顶层 trace_id 做日志与追踪的关联跳转）。
//
// 为此 contextHandler 自行记录 WithAttrs / WithGroup 的调用序列，在 Handle 时按序折叠为嵌套分组，
// 只把不含分组的结果交给下层处理器。
type contextHandler struct {
	next slog.Handler
	goas []groupOrAttrs // 按调用顺序记录的分组与属性
}

type groupOrAttrs struct {
	group string      // 非空表示一次 WithGroup
	attrs []slog.Attr // 否则为一次 WithAttrs
}

func (h *contextHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.next.Enabled(ctx, l)
}

func (h *contextHandler) Handle(ctx context.Context, r slog.Record) error {
	out := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	if ctx != nil {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			out.AddAttrs(
				slog.String(KeyTraceID, sc.TraceID().String()),
				slog.String(KeySpanID, sc.SpanID().String()),
			)
		}
		if fields, ok := ctx.Value(fieldsKey{}).([]slog.Attr); ok {
			out.AddAttrs(fields...)
		}
	}
	attrs := make([]slog.Attr, 0, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, a)
		return true
	})
	// 由内向外折叠：记录属性位于最内层分组中。
	for i := len(h.goas) - 1; i >= 0; i-- {
		g := h.goas[i]
		if g.group != "" {
			attrs = []slog.Attr{{Key: g.group, Value: slog.GroupValue(attrs...)}}
			continue
		}
		attrs = append(append(make([]slog.Attr, 0, len(g.attrs)+len(attrs)), g.attrs...), attrs...)
	}
	out.AddAttrs(attrs...)
	return h.next.Handle(ctx, out)
}

func (h *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	return h.with(groupOrAttrs{attrs: attrs})
}

func (h *contextHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return h.with(groupOrAttrs{group: name})
}

func (h *contextHandler) with(g groupOrAttrs) *contextHandler {
	goas := make([]groupOrAttrs, len(h.goas), len(h.goas)+1)
	copy(goas, h.goas)
	return &contextHandler{next: h.next, goas: append(goas, g)}
}

type (
	fieldsKey struct{}
	loggerKey struct{}
)

// WithFields 返回携带请求级日志字段的 context；同名字段以后添加的为准。
func WithFields(ctx context.Context, attrs ...slog.Attr) context.Context {
	if len(attrs) == 0 {
		return ctx
	}
	prev, _ := ctx.Value(fieldsKey{}).([]slog.Attr)
	merged := make([]slog.Attr, 0, len(prev)+len(attrs))
	for _, p := range prev {
		if !containsKey(attrs, p.Key) {
			merged = append(merged, p)
		}
	}
	merged = append(merged, attrs...)
	return context.WithValue(ctx, fieldsKey{}, merged)
}

// Fields 返回 context 中的请求级日志字段。
func Fields(ctx context.Context) []slog.Attr {
	fields, _ := ctx.Value(fieldsKey{}).([]slog.Attr)
	return fields
}

func containsKey(attrs []slog.Attr, key string) bool {
	for _, a := range attrs {
		if a.Key == key {
			return true
		}
	}
	return false
}

// Into 将日志器放入 context。
func Into(ctx context.Context, l *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerKey{}, l)
}

// From 从 context 取出日志器；不存在时返回 slog.Default()。
func From(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(loggerKey{}).(*slog.Logger); ok && l != nil {
		return l
	}
	return slog.Default()
}

// Err 返回统一的错误字段；errorx 错误会额外输出 error_reason。
func Err(err error) slog.Attr {
	if err == nil {
		return slog.Attr{}
	}
	var e *errorx.Error
	if errors.As(err, &e) {
		return slog.Group("",
			slog.String(KeyError, err.Error()),
			slog.String(KeyReason, e.Reason()),
		)
	}
	return slog.String(KeyError, err.Error())
}
