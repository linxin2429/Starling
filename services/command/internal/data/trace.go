package data

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func parentTrace(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// Begin 为每次实际取得租约的下发创建 span。补发来自独立的消息链路，只链接原创建请求。
func (m *Metrics) Begin(ctx context.Context, trigger string,
	c biz.Command,
) (context.Context, func(biz.Result, time.Duration)) {
	attrs := trace.WithAttributes(
		attribute.String("iot.tenant_id", c.TenantID.String()), attribute.String("iot.device_id", c.DeviceID.String()),
		attribute.String("iot.mid", c.ID.String()), attribute.String("iot.trigger", trigger),
	)
	opts := []trace.SpanStartOption{attrs}
	if a := c.Rule; a != nil {
		opts = append(opts, trace.WithAttributes(
			attribute.String("iot.rule_id", a.RuleID.String()),
			attribute.String("iot.rule_version_id", a.VersionID.String()),
			attribute.String("iot.action_id", a.ActionID.String()),
			attribute.String("iot.root_mid", a.RootMID.String()),
			attribute.String("iot.causation_mid", a.CausationMID.String()), attribute.Int("iot.hop", int(a.Hop)),
		))
	}
	if c.TraceParent != "" {
		carrier := propagation.MapCarrier{"traceparent": c.TraceParent}
		prior := propagation.TraceContext{}.Extract(ctx, carrier)
		if linked := trace.SpanContextFromContext(prior); linked.IsValid() {
			opts = append(opts, trace.WithLinks(trace.Link{SpanContext: linked}))
		}
	}
	tracer := otel.Tracer("github.com/linxin2429/Starling/services/command/internal/data")
	ctx, span := tracer.Start(ctx, "command.dispatch", opts...)
	return ctx, func(result biz.Result, elapsed time.Duration) {
		span.SetAttributes(attribute.String("iot.result", string(result)))
		m.Dispatch(ctx, trigger, result, elapsed)
		m.log.InfoContext(ctx, "指令下发", "mid", c.ID.String(), "trigger", trigger, "result", string(result),
			"duration_ms", elapsed.Milliseconds())
		span.End()
	}
}
