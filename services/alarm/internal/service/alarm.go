package service

import (
	"context"
	"time"
	"uuid"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

func (s *Server) historyCutoff() time.Time {
	return s.Engine.Clock.Now().UTC().Truncate(time.Microsecond).Add(-s.Engine.Config.Retention)
}

func alarm(i biz.Incident, cutoff time.Time) *v1.Alarm {
	historyStart := i.RaisedAt
	if historyStart.Before(cutoff) {
		historyStart = cutoff
	}
	return &v1.Alarm{
		Name: "alarms/" + i.ID, PolicyId: i.PolicyID, OpeningRevision: i.OpeningRevision,
		LastSignalRevision: i.LastSignalRevision,
		Object:             contract.Object(i.Object), DedupValues: i.Values,
		State: v1.AlarmState(i.State), Level: i.Level,
		HitCount: i.HitCount, RaiseTime: contract.Stamp(i.RaisedAt), LastHitTime: contract.Stamp(i.LastHitAt),
		AcknowledgeTime: contract.Stamp(i.AcknowledgedAt), Acknowledger: i.Acknowledger,
		ClearTime: contract.Stamp(i.ClearedAt),
		ClearMode: i.ClearMode, ClearReason: i.ClearReason, CloseTime: contract.Stamp(i.ClosedAt),
		Conclusion: i.Conclusion,
		Stage:      i.Stage, Disposition: i.Disposition, ReviewRequired: i.ReviewRequired,
		FirstEvidence: contract.Evidence(i.FirstEvidence),
		LastEvidence:  contract.Evidence(i.LastEvidence), Revision: i.DisplayRevision,
		UpdateTime:       contract.Stamp(i.UpdatedAt),
		Etag:             aip.Etag(i.Revision),
		HistoryStartTime: contract.Stamp(historyStart), HistoryTruncated: i.RaisedAt.Before(historyStart),
	}
}

func alarmFields() map[string]listing.FilterField {
	return map[string]listing.FilterField{
		"state": {}, "level": {Ordered: true}, "device_id": {}, "policy_id": {}, "product_id": {}, "disposition": {},
		"raise_time": {Ordered: true}, "raised_at": {Ordered: true}, "update_time": {Ordered: true},
	}
}

// GetAlarm 返回当前可见的实例。控制 etag 与展示版本彼此独立。
func (s *Server) GetAlarm(ctx context.Context, in *v1.GetAlarmRequest) (*v1.Alarm, error) {
	c, err := namedRequest(ctx, in, v1.AlarmService_GetAlarm_FullMethodName, "alarm", "read", "alarms", in.GetName())
	if err != nil {
		return nil, err
	}
	row, err := s.Engine.Alarm(ctx, c)
	if err != nil {
		return nil, err
	}
	return alarm(row, s.historyCutoff()), nil
}

// ListAlarms 先取数据权限交集，再统计、排序和分页。
func (s *Server) ListAlarms(ctx context.Context, in *v1.ListAlarmsRequest) (*v1.ListAlarmsResponse, error) {
	method := v1.AlarmService_ListAlarms_FullMethodName
	c, err := request(ctx, in, method, "alarm", "read")
	if err != nil {
		return nil, err
	}
	filter := []any{in.GetDeviceIds(), in.GetPlatform()}
	q, pg, err := s.list(ctx, method, in, filter, alarmFields(), "raise_time", "update_time", "level")
	if err != nil {
		return nil, err
	}
	result, err := s.Engine.Alarms(ctx, c, q, in.GetDeviceIds(), in.GetPlatform())
	if err != nil {
		return nil, err
	}
	rows, token, err := pagination.Finish(s.Pager, pg, result.Rows)
	if err != nil {
		return nil, err
	}
	// 整页使用同一个历史保留期边界。
	cutoff := s.historyCutoff()
	return &v1.ListAlarmsResponse{
		Alarms: contract.Map(rows, func(i biz.Incident) *v1.Alarm { return alarm(i, cutoff) }), NextPageToken: token,
		TotalSize: count(result.Total),
	}, nil
}

func (s *Server) handle(ctx context.Context, in resource, method, action, change, reason, body string,
) (*v1.Alarm, error) {
	c, err := namedRequest(ctx, in, method, "alarm", action, "alarms", in.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := revision(ctx, in.GetEtag())
	if err != nil {
		return nil, err
	}
	result, err := s.Engine.Handle(ctx, c, biz.Operation{Kind: change, Expected: rev, Reason: reason}, body)
	if err != nil {
		return nil, err
	}
	return alarm(result, s.historyCutoff()), nil
}

// AcknowledgeAlarm 记录首次接手并阻止以后升级。
func (s *Server) AcknowledgeAlarm(ctx context.Context, in *v1.AcknowledgeAlarmRequest) (*v1.Alarm, error) {
	return s.handle(ctx, in, v1.AlarmService_AcknowledgeAlarm_FullMethodName, "acknowledged", biz.Accepted, "", "")
}

// AddAlarmNote 仅允许接手后或关闭前的清除状态追加已署名备注。
func (s *Server) AddAlarmNote(ctx context.Context, in *v1.AddAlarmNoteRequest) (*v1.Alarm, error) {
	return s.handle(ctx, in, v1.AlarmService_AddAlarmNote_FullMethodName, "noted", biz.Noted, "", in.GetContent())
}

// ClearAlarm 以用户明确的原因结束当前异常，持续性条件仍等待真实退出信号。
func (s *Server) ClearAlarm(ctx context.Context, in *v1.ClearAlarmRequest) (*v1.Alarm, error) {
	return s.handle(ctx, in, v1.AlarmService_ClearAlarm_FullMethodName, "cleared", biz.Resolved, in.GetReason(), "")
}

// CloseAlarm 仅关闭已解除的指定事故。
func (s *Server) CloseAlarm(ctx context.Context, in *v1.CloseAlarmRequest) (*v1.Alarm, error) {
	return s.handle(ctx, in, v1.AlarmService_CloseAlarm_FullMethodName, "closed", biz.Concluded, in.GetConclusion(), "")
}

// GetAlarmNote 经过独立权限和可见性验证，正文只能从本接口取得。
func (s *Server) GetAlarmNote(ctx context.Context, in *v1.GetAlarmNoteRequest) (*v1.AlarmNote, error) {
	c, err := namedRequest(ctx, in, v1.AlarmService_GetAlarmNote_FullMethodName,
		"note", "read", "alarmNotes", in.GetName())
	if err != nil {
		return nil, err
	}
	v, body, err := s.Engine.Note(ctx, c, contract.Time(in.GetCreateTime()))
	if err != nil {
		return nil, err
	}
	return &v1.AlarmNote{
		Name: in.GetName(), AlarmId: v.AlarmID, Author: v.Actor, CreateTime: contract.Stamp(v.CreatedAt), Content: body,
	}, nil
}

// RetryAlarmNotification 只对原通知中的明确失败项申请重试。
func (s *Server) RetryAlarmNotification(ctx context.Context, in *v1.RetryAlarmNotificationRequest) (
	*v1.RetryAlarmNotificationResponse, error,
) {
	method := v1.AlarmService_RetryAlarmNotification_FullMethodName
	c, err := namedRequest(ctx, in, method, "notification", "retried", "alarmNotifications", in.GetName())
	if err != nil {
		return nil, err
	}
	if c.RequestID == "" {
		c.RequestID = uuid.NewV4().String()
	}
	r, err := s.Engine.Retry(ctx, c, in.GetExpectedRevision())
	if err != nil {
		return nil, err
	}
	return &v1.RetryAlarmNotificationResponse{Status: r.State, Revision: r.Revision}, nil
}
