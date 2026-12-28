package service

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type resultCounter struct {
	count  int
	parent *trace.SpanContext
}

func (r *resultCounter) Message(_ context.Context, _ string, parent *trace.SpanContext) {
	r.count++
	r.parent = parent
}

func TestUplinkDiagnostic(t *testing.T) {
	t.Parallel()
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID(idgen.New()), SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled,
	})
	batch := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID(idgen.New()), SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(t.Context(), batch)
	for _, tt := range []struct {
		level, result string
		publish       bool
	}{
		{"debug", "ok", true},
		{"debug", "device_error", true},
		{"debug", "ok", false},
		{"info", "ok", true},
	} {
		t.Run(tt.level+"-"+tt.result, func(t *testing.T) {
			var out bytes.Buffer
			logger, _, err := log.New(log.Config{Format: "json", Level: tt.level}, &out)
			require.NoError(t, err)
			counts := new(resultCounter)
			c := Consumers{metrics: counts, reporter: NewReporter(clock.Real(), logger)}
			e := biz.Envelope{MID: idgen.New(), TraceParent: &sc, Payload: []byte("private-sample"), Topic: "private-topic"}
			if tt.publish {
				e.Kind = biz.Publish
			}
			c.observeResult(ctx, e, tt.result)
			require.Equal(t, 1, counts.count)
			require.Equal(t, tt.publish, counts.parent != nil)
			if !tt.publish || tt.level != "debug" {
				require.Empty(t, out.String())
				return
			}
			fields := map[string]any{}
			require.NoError(t, json.Unmarshal(out.Bytes(), &fields))
			require.Equal(t, e.MID.String(), fields["mid"])
			require.Equal(t, tt.result, fields["result"])
			require.Equal(t, sc.TraceID().String(), fields["trace_id"])
			require.NotContains(t, out.String(), "private-")
		})
	}
}
