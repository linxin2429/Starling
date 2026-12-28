//go:build integration

package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
)

// 上传完成的 span 在 SDK 收到真实应答后结束。用这一点精确停在 PG 终态事务之前，
// 无需修改业务实现，也不靠时延碰撞来触发取消与撤权。
type settlementTrace struct {
	trace.TracerProvider
	next atomic.Pointer[settlementBarrier]
}

type settlementBarrier struct{ arrived, resume chan struct{} }

func (s *settlementTrace) Tracer(name string, o ...trace.TracerOption) trace.Tracer {
	return settlementTracer{Tracer: s.TracerProvider.Tracer(name, o...), hooks: s}
}

type settlementTracer struct {
	trace.Tracer
	hooks *settlementTrace
}

func (s settlementTracer) Start(ctx context.Context, name string, o ...trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := s.Tracer.Start(ctx, name, o...)
	if name == "oss.complete_multipart" {
		if b := s.hooks.next.Swap(nil); b != nil {
			return ctx, settlementSpan{Span: span, barrier: b}
		}
	}
	return ctx, span
}

type settlementSpan struct {
	trace.Span
	barrier *settlementBarrier
}

func (s settlementSpan) End(o ...trace.SpanEndOption) {
	close(s.barrier.arrived)
	<-s.barrier.resume
	s.Span.End(o...)
}

func (r *dlqRig) checkInFlightCompletion(t *testing.T, f *exportFixture, change string) {
	t.Helper()
	f.revoke.Store(false)
	barrier := &settlementBarrier{arrived: make(chan struct{}), resume: make(chan struct{})}
	release := sync.OnceFunc(func() { close(barrier.resume) })
	defer release()
	f.hooks.next.Store(barrier)
	ctx := dlqCaller(t, "owner")
	task, err := r.exports.CreateDataExportTask(ctx, f.request(datav1.DataExportTask_FORMAT_CSV))
	require.NoError(t, err)
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	select {
	case <-barrier.arrived:
	case <-wait.Done():
		t.Fatal("分片未能到达预期提交位置")
	}
	want := datav1.DataExportTask_STATE_CANCELED
	var code codes.Code
	switch change {
	case "coverage":
		f.revision.Add(1)
		want, code = datav1.DataExportTask_STATE_FAILED, codes.FailedPrecondition
	case "revoke":
		f.revoke.Store(true)
		want, code = datav1.DataExportTask_STATE_FAILED, codes.PermissionDenied
	case "cancel":
		requested, err := r.exports.CancelDataExportTask(ctx, &datav1.CancelDataExportTaskRequest{
			RequestId: uuid.NewString(), Name: task.Name,
		})
		require.NoError(t, err)
		require.True(t, requested.CancelRequested)
	}
	release()
	end := r.exportWait(t, task.Name, want)
	if code != codes.OK {
		require.EqualValues(t, code, end.GetError().GetCode())
	}
	require.Nil(t, end.GetResult())
	f.revoke.Store(false)
	_, err = r.exports.GenerateDataExportTaskDownloadUrl(ctx, &datav1.GenerateDataExportTaskDownloadUrlRequest{
		RequestId: uuid.NewString(), Name: task.Name,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}
