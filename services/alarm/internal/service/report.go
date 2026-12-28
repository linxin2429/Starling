package service

import (
	"context"
	"time"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

func record(v biz.Record) *v1.AlarmRecord {
	out := &v1.AlarmRecord{
		Name: "alarmRecords/" + v.ID, AlarmId: v.AlarmID, PolicyId: v.PolicyID, PolicyRevision: v.PolicyRevision,
		BindingId: v.BindingID, VersionId: v.VersionID, ActionId: v.ActionID, Mid: v.Cause.Mid,
		RootMid: v.Cause.RootMid, CausationMid: v.Cause.CausationMid, Hop: v.Cause.Hop, Change: v.Change,
		Reason: v.Reason, Actor: v.Actor, HitCount: v.HitCount, Revision: v.Revision,
		CreateTime:     contract.Stamp(v.CreatedAt),
		NotificationId: v.NotificationID, Object: contract.Object(v.Object),
		Level: v.Level, Stage: v.Stage, Disposition: v.Disposition, RecheckTime: contract.Stamp(v.RecheckAt),
		MatchesTruncated: len(v.Matches) > 100,
		Matches: contract.Map(v.Matches[:min(100, len(v.Matches))], func(m biz.Match) *v1.SuppressionMatch {
			return &v1.SuppressionMatch{
				ReferenceId: m.ReferenceID, Reason: m.Reason,
				Revision: m.Revision, EndTime: contract.Stamp(m.End),
			}
		}),
	}
	if v.Change == biz.Noted {
		out.Note = "alarmNotes/" + v.ID
	}
	return out
}

func pageKey(pos pagination.Position) (biz.RecordCursor, error) {
	var key biz.RecordCursor
	if len(pos.Keyset) == 0 && pos.Offset == 0 {
		return key, nil
	}
	if len(pos.Keyset) != 2 || pos.Offset != 0 || !biz.IsID(pos.Keyset[1]) {
		return key, badToken()
	}
	at, err := time.Parse(time.RFC3339Nano, pos.Keyset[0])
	if err != nil {
		return key, badToken()
	}
	return biz.RecordCursor{At: at, ID: pos.Keyset[1]}, nil
}

func badToken() error { return errorx.InvalidField("page_token", "分页游标不匹配") }

// ListAlarmRecords 只接受带有明确引用和时间窗口的键集查询。
func (s *Server) ListAlarmRecords(ctx context.Context, in *v1.ListAlarmRecordsRequest,
) (*v1.ListAlarmRecordsResponse, error) {
	method := v1.AlarmService_ListAlarmRecords_FullMethodName
	c, err := request(ctx, in, method, "record", "read")
	if err != nil {
		return nil, err
	}
	q := biz.Query{
		Start: contract.Time(in.GetStartTime()), End: contract.Time(in.GetEndTime()),
		AlarmID: in.GetAlarmId(), Mid: in.GetMid(),
		RootMid: in.GetRootMid(), ActionID: in.GetActionId(), Platform: in.GetPlatform(), DeviceIDs: in.GetDeviceIds(),
	}
	hash, err := pages(ctx, method, q)
	if err != nil {
		return nil, err
	}
	p := s.Pager.Codec()
	pos, err := p.Resolve(pagination.Request{PageToken: in.GetPageToken(), PageSize: in.GetPageSize()}, hash)
	if err != nil {
		return nil, err
	}
	cursor, err := pageKey(pos)
	if err != nil {
		return nil, err
	}
	rows, err := s.Engine.History(ctx, c, q, cursor, int(pos.FetchSize()))
	if err != nil {
		return nil, err
	}
	trimmed := pagination.Trim(pos, rows)
	result := &v1.ListAlarmRecordsResponse{AlarmRecords: contract.Map(trimmed, record)}
	if pos.HasMore(len(rows)) {
		last := trimmed[len(trimmed)-1]
		result.NextPageToken, err = p.NextKeyset(true, []string{last.CreatedAt.Format(time.RFC3339Nano), last.ID}, hash)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func group(g biz.Summary) *v1.AlarmStatisticGroup {
	out := &v1.AlarmStatisticGroup{
		Key: g.Key, InstanceCount: g.Instances, ActiveCount: g.Active, HitCount: g.Hits,
		AcknowledgedCount: g.Acknowledged, ClearedCount: g.Cleared, AutomaticCount: g.Automatic, ManualCount: g.Manual,
		UnacknowledgedCount: g.Instances - g.Acknowledged, AcknowledgeSumMs: g.AckSumMS, ClearSumMs: g.ClearSumMS,
	}
	if g.Acknowledged != 0 {
		out.MttaMs = new(float64(g.AckSumMS) / float64(g.Acknowledged))
	}
	if g.Cleared != 0 {
		out.MttrMs = new(float64(g.ClearSumMS) / float64(g.Cleared))
	}
	return out
}

// GetAlarmStatistics 分组与总计使用同一快照，零样本均值按缺失返回。
func (s *Server) GetAlarmStatistics(ctx context.Context, in *v1.GetAlarmStatisticsRequest,
) (*v1.AlarmStatistics, error) {
	c, err := request(ctx, in, v1.AlarmService_GetAlarmStatistics_FullMethodName, "alarm", "statistics")
	if err != nil {
		return nil, err
	}
	q := biz.Query{
		Start: contract.Time(in.GetStartTime()), End: contract.Time(in.GetEndTime()),
		Snapshot:  contract.Time(in.GetSnapshotTime()),
		DeviceIDs: in.GetDeviceIds(), Platform: in.GetPlatform(), TimeZone: in.GetTimeZone(), GroupBy: in.GetGroupBy(),
		Top: in.GetTopN(), RankHits: in.GetRankHits(), Filter: in.GetFilter(),
	}
	q.Conditions, err = listing.ParseFilter(q.Filter, statisticsFields())
	if err != nil {
		return nil, err
	}
	result, err := s.Engine.Statistics(ctx, c, q)
	if err != nil {
		return nil, err
	}
	return &v1.AlarmStatistics{
		Summary: group(result.Total), Groups: contract.Map(result.Groups, group),
		StartTime: contract.Stamp(result.Query.Start),
		EndTime:   contract.Stamp(result.Query.End), SnapshotTime: contract.Stamp(result.Query.Snapshot),
		TimeZone: result.Query.TimeZone,
	}, nil
}

// 统计与统计导出必须按观察时刻可重建的首次开单维度筛选。
func statisticsFields() map[string]listing.FilterField {
	fields := alarmFields()
	delete(fields, "state")
	delete(fields, "update_time")
	return fields
}
