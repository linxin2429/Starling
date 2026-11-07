package log_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/log"
)

func decode(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var m map[string]any
		require.NoError(t, json.Unmarshal(line, &m), string(line))
		out = append(out, m)
	}
	return out
}

func spanCtx(t *testing.T) context.Context {
	t.Helper()
	tid, err := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	require.NoError(t, err)
	sid, err := trace.SpanIDFromHex("0102030405060708")
	require.NoError(t, err)
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled})
	return trace.ContextWithSpanContext(context.Background(), sc)
}

func TestJSONLoggerWithContextFields(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	l, lv, err := log.New(log.Config{Level: "debug"}, &buf, slog.String(log.KeyService, "device"))
	require.NoError(t, err)
	assert.Equal(t, slog.LevelDebug, lv.Level())

	ctx := log.WithFields(spanCtx(t), slog.String(log.KeyTenantID, "t1"), slog.String(log.KeyRequestID, "r1"))
	ctx = log.WithFields(ctx, slog.String(log.KeyTenantID, "t2")) // 覆盖同名字段
	ctx = log.WithFields(ctx)                                     // 无字段时原样返回
	l.With("k", "v").WithGroup("g").InfoContext(ctx, "你好", "n", 1)

	recs := decode(t, &buf)
	require.Len(t, recs, 1)
	r := recs[0]
	assert.Equal(t, "你好", r["msg"])
	assert.Equal(t, "device", r[log.KeyService])
	assert.Equal(t, "0102030405060708090a0b0c0d0e0f10", r[log.KeyTraceID])
	assert.Equal(t, "0102030405060708", r[log.KeySpanID])
	assert.Equal(t, "v", r["k"])
	assert.Equal(t, "t2", r[log.KeyTenantID], "请求级字段位于顶层，且后添加的覆盖先添加的")
	assert.Equal(t, "r1", r[log.KeyRequestID])
	g, ok := r["g"].(map[string]any)
	require.True(t, ok, "记录属性应位于分组 g 下")
	assert.InDelta(t, 1.0, g["n"], 1e-9)
	assert.NotContains(t, g, log.KeyTraceID, "trace_id 不受分组影响")
	assert.Len(t, log.Fields(ctx), 2)
}

func TestLevelsAndFormats(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	l, lv, err := log.New(log.Config{Level: "warn", Format: "text"}, &buf)
	require.NoError(t, err)
	l.Info("不输出")
	l.Warn("输出")
	assert.NotContains(t, buf.String(), "不输出")
	assert.Contains(t, buf.String(), "输出")
	lv.Set(slog.LevelDebug)
	l.Debug("动态调整后输出")
	assert.Contains(t, buf.String(), "动态调整后输出")

	for in, want := range map[string]slog.Level{
		"": slog.LevelInfo, "INFO": slog.LevelInfo, "debug": slog.LevelDebug,
		"warning": slog.LevelWarn, "error": slog.LevelError,
	} {
		got, err := log.ParseLevel(in)
		require.NoError(t, err, in)
		assert.Equal(t, want, got, in)
	}
	_, err = log.ParseLevel("verbose")
	require.Error(t, err)

	_, _, err = log.New(log.Config{Level: "bad"}, &buf)
	require.Error(t, err)
	_, _, err = log.New(log.Config{Format: "xml"}, &buf)
	require.Error(t, err)
}

func TestIntoFrom(t *testing.T) {
	t.Parallel()
	l, _, err := log.New(log.Config{}, &bytes.Buffer{})
	require.NoError(t, err)
	ctx := log.Into(context.Background(), l)
	assert.Same(t, l, log.From(ctx))
	assert.Same(t, slog.Default(), log.From(context.Background()))
}

func TestErrAttr(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	l, _, err := log.New(log.Config{}, &buf)
	require.NoError(t, err)
	domainErr := fmt.Errorf("包装: %w", errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在"))
	l.Error("失败", log.Err(domainErr))
	l.Error("失败", log.Err(errors.New("boom")))
	l.Error("无错误", log.Err(nil))

	recs := decode(t, &buf)
	require.Len(t, recs, 3)
	assert.Equal(t, "DEVICE_NOT_FOUND", recs[0][log.KeyReason])
	assert.Contains(t, recs[0][log.KeyError], "设备不存在")
	assert.Equal(t, "boom", recs[1][log.KeyError])
	assert.NotContains(t, recs[1], log.KeyReason)
	assert.NotContains(t, recs[2], log.KeyError)
}

func TestRedaction(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	l, _, err := log.New(log.Config{}, &buf)
	require.NoError(t, err)
	l.Info("连接", "password", log.Secret("p@ss"))
	assert.NotContains(t, buf.String(), "p@ss")
	assert.Contains(t, buf.String(), "******")
	assert.Equal(t, "******", log.Secret("x").String())

	tests := []struct {
		in   string
		keep int
		want string
	}{
		{"13812345678", 3, "138*****678"},
		{"张三丰", 1, "张*丰"},
		{"ab", 1, "**"},
		{"", 2, ""},
		{"abc", -1, "***"},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, log.Mask(tt.in, tt.keep), tt.in)
	}
}
