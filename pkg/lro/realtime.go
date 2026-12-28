package lro

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/mq"
)

// collectionPattern 与 TaskUpdate.name 中的集合段约束一致。
var collectionPattern = regexp.MustCompile(`^[a-z][a-zA-Z0-9]{0,62}$`)

func (s *Store) prepareUpdates() error {
	if s.publisher == nil {
		return nil
	}
	for kind, collection := range s.collections {
		if err := validKind(kind); err != nil {
			return err
		}
		if !collectionPattern.MatchString(collection) {
			return fmt.Errorf("%w: 种类 %q 的任务集合名非法", ErrInvalidTask, kind)
		}
		s.metrics.pushErrors.WithLabelValues(s.svc, kind)
	}
	return nil
}

func (s *Store) checkKind(kind string) error {
	if err := validKind(kind); err != nil {
		return err
	}
	if s.publisher != nil && s.collections[kind] == "" {
		return fmt.Errorf("%w: 种类 %q 没有登记任务集合名", ErrInvalidTask, kind)
	}
	return nil
}

// publishUpdate 只在提交后执行。进度推送至多一次，失败不能导致步骤重投或重跑终态钩子。
func (s *Store) publishUpdate(ctx context.Context, t *Task) {
	if s.publisher == nil || s.notifyTask != nil && !s.notifyTask(t) {
		return
	}
	collection := s.collections[t.Kind]
	// 旧版本遗留的任务仍可能被取消或清理。缺失登记时不发送非法资源名。
	if collection == "" {
		metrics.AddCtx(ctx, s.metrics.pushErrors.WithLabelValues(s.svc, t.Kind), 1)
		return
	}
	// PostgreSQL timestamptz 以微秒存储，保持推送与重新读取的任务行一致。
	update := &eventv1.TaskUpdate{
		TenantId: t.TenantID.String(), Name: collection + "/" + t.ID.String(), Service: s.svc, Kind: t.Kind,
		State: updateState(t.State), ProgressPercent: int32(t.ProgressPercent), //nolint:gosec // 任务行约束为 0 到 100
		CreatedBy: t.CreatedBy, UpdateTime: timestamppb.New(t.ProgressTime.Truncate(time.Microsecond)),
		ErrorReason: failureReason(t),
	}
	if err := s.publisher.PublishCore(ctx, mq.Event{
		Subject: mq.RealtimeSubject(t.TenantID, "task"), Type: mq.TaskUpdatedType(s.svc, t.Kind),
		Tenant: t.TenantID, Time: t.ProgressTime, Payload: update,
	}); err != nil {
		metrics.AddCtx(ctx, s.metrics.pushErrors.WithLabelValues(s.svc, t.Kind), 1)
	}
}

func updateState(state State) eventv1.TaskUpdate_State {
	switch state {
	case StateQueued:
		return eventv1.TaskUpdate_STATE_QUEUED
	case StateRunning:
		return eventv1.TaskUpdate_STATE_RUNNING
	case StateSucceeded:
		return eventv1.TaskUpdate_STATE_SUCCEEDED
	case StateFailed:
		return eventv1.TaskUpdate_STATE_FAILED
	case StateCanceled:
		return eventv1.TaskUpdate_STATE_CANCELED
	default:
		return eventv1.TaskUpdate_STATE_UNSPECIFIED
	}
}

func failureReason(t *Task) string {
	if t.State != StateFailed {
		return ""
	}
	for _, detail := range t.Error.GetDetails() {
		var info errdetails.ErrorInfo
		if detail.MessageIs(&info) && detail.UnmarshalTo(&info) == nil {
			return info.GetReason()
		}
	}
	return ""
}
