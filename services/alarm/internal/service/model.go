package service

import (
	"google.golang.org/protobuf/types/known/durationpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

func alarmTemplate(v biz.Resource) *v1.AlarmTemplate {
	return &v1.AlarmTemplate{
		Name: "alarmTemplates/" + v.ID, DisplayName: v.DisplayName, Spec: contract.Spec(v.Spec),
		Overridable: v.Overridable,
		Revision:    v.Active, CreateTime: contract.Stamp(v.CreatedAt), UpdateTime: contract.Stamp(v.UpdatedAt),
		Etag: aip.Etag(v.Revision),
	}
}

func parseAlarmTemplate(v *v1.AlarmTemplate) biz.Definition {
	return biz.Definition{
		DisplayName: v.GetDisplayName(), Spec: contract.ParseSpec(v.GetSpec()),
		Overridable: v.GetOverridable(),
	}
}

func route(r biz.Route) *v1.AlarmRoute {
	if r.ID == "" {
		return nil
	}
	return &v1.AlarmRoute{RouteId: r.ID, RouteRevision: r.Revision}
}

func parseRoute(r *v1.AlarmRoute) biz.Route {
	return biz.Route{ID: r.GetRouteId(), Revision: r.GetRouteRevision()}
}

func alarmPolicy(v biz.Resource) *v1.AlarmPolicy {
	out := &v1.AlarmPolicy{
		Name: "alarmPolicies/" + v.ID, DisplayName: v.DisplayName, Level: v.Level, Spec: contract.Spec(v.Spec),
		TemplateId: v.TemplateID, TemplateRevision: v.TemplateRevision,
		Route: route(v.Route), NotifyClear: v.NotifyClear,
		DesiredRevision: v.Desired, ActiveRevision: v.Active, SyncStatus: v.Status, BindingId: v.BindingID,
		VersionId: v.VersionID, EffectiveTime: contract.Stamp(v.EffectiveAt), Diagnostic: v.Diagnostic,
		CreateTime: contract.Stamp(v.CreatedAt), UpdateTime: contract.Stamp(v.UpdatedAt), Etag: aip.Etag(v.Revision),
		Escalations: contract.Map(v.Escalations, func(e biz.Escalation) *v1.AlarmEscalation {
			return &v1.AlarmEscalation{Offset: durationpb.New(e.Offset), Route: route(e.Route)}
		}),
	}
	if b := v.Storm; b != nil {
		out.Storm = &v1.AlarmStorm{Window: durationpb.New(b.Window), Threshold: b.Threshold}
	}
	if h := v.Inhibition; h != nil {
		out.Inhibition = &v1.AlarmInhibition{
			ParentPolicyId: h.ParentPolicyID, ParentDeviceId: h.ParentDeviceID, ChildDeviceIds: h.ChildDeviceIDs,
		}
	}
	return out
}

func parseAlarmPolicy(p *v1.AlarmPolicy) biz.Definition {
	d := biz.Definition{
		DisplayName: p.GetDisplayName(), Level: p.GetLevel(), Spec: contract.ParseSpec(p.GetSpec()),
		TemplateID: p.GetTemplateId(), TemplateRevision: p.GetTemplateRevision(), Route: parseRoute(p.GetRoute()),
		NotifyClear: p.GetNotifyClear(),
		Escalations: contract.Map(p.GetEscalations(), func(e *v1.AlarmEscalation) biz.Escalation {
			return biz.Escalation{Offset: e.GetOffset().AsDuration(), Route: parseRoute(e.GetRoute())}
		}),
	}
	if b := p.GetStorm(); b != nil {
		d.Storm = &biz.Storm{Window: b.GetWindow().AsDuration(), Threshold: b.GetThreshold()}
	}
	if h := p.GetInhibition(); h != nil {
		d.Inhibition = &biz.Inhibition{
			ParentPolicyID: h.GetParentPolicyId(), ParentDeviceID: h.GetParentDeviceId(),
			ChildDeviceIDs: h.GetChildDeviceIds(),
		}
	}
	return d
}

func alarmSilence(v biz.Resource) *v1.AlarmSilence {
	q := v.Quiet
	out := &v1.AlarmSilence{
		Name: "alarmSilences/" + v.ID, DisplayName: v.DisplayName, PolicyId: q.PolicyID, DeviceIds: q.DeviceIDs,
		Levels: q.Levels, StartTime: contract.Stamp(q.Start), EndTime: contract.Stamp(q.End), Reason: q.Reason,
		Revision: v.Revision, CreateTime: contract.Stamp(v.CreatedAt), UpdateTime: contract.Stamp(v.UpdatedAt),
		Etag: aip.Etag(v.Revision),
	}
	if w := q.Weekly; w != nil {
		out.Weekly = &v1.WeeklySilence{
			Weekday: w.Weekday, StartMinute: w.StartMinute, EndMinute: w.EndMinute,
			TimeZone: w.TimeZone, TzdbVersion: w.TZDB,
		}
	}
	return out
}

func parseAlarmSilence(v *v1.AlarmSilence) biz.Definition {
	q := biz.Quiet{
		PolicyID: v.GetPolicyId(), DeviceIDs: v.GetDeviceIds(), Levels: v.GetLevels(),
		Start: contract.Time(v.GetStartTime()),
		End:   contract.Time(v.GetEndTime()), Reason: v.GetReason(),
	}
	if w := v.GetWeekly(); w != nil {
		q.Weekly = &biz.Weekly{
			Slot:     biz.Slot{Weekday: w.GetWeekday(), StartMinute: w.GetStartMinute(), EndMinute: w.GetEndMinute()},
			TimeZone: w.GetTimeZone(), TZDB: w.GetTzdbVersion(),
		}
	}
	return biz.Definition{DisplayName: v.GetDisplayName(), Quiet: q}
}

func interval(v biz.Period) *v1.OnCallInterval {
	return &v1.OnCallInterval{StartTime: contract.Stamp(v.Start), EndTime: contract.Stamp(v.End), UserIds: v.UserIDs}
}

func onCallGroup(v biz.Resource) *v1.OnCallGroup {
	s := v.Roster
	return &v1.OnCallGroup{
		Name: "onCallGroups/" + v.ID, DisplayName: v.DisplayName, TimeZone: s.TimeZone, TzdbVersion: s.TZDB,
		AnchorDate: s.AnchorDate, Weeks: s.Weeks, FallbackUserIds: s.Fallback,
		Exceptions: contract.Map(s.Exceptions, interval),
		Shifts: contract.Map(s.Shifts, func(shift biz.Shift) *v1.OnCallShift {
			return &v1.OnCallShift{
				Week: shift.Week, Weekday: shift.Weekday, StartMinute: shift.StartMinute,
				EndMinute: shift.EndMinute, UserIds: shift.UserIDs,
			}
		}),
		Revision: v.Active, EffectiveTime: contract.Stamp(v.EffectiveAt), CreateTime: contract.Stamp(v.CreatedAt),
		UpdateTime: contract.Stamp(v.UpdatedAt), Etag: aip.Etag(v.Revision),
	}
}

func parseOnCallGroup(v *v1.OnCallGroup) biz.Definition {
	s := biz.Roster{
		TimeZone: v.GetTimeZone(), TZDB: v.GetTzdbVersion(), AnchorDate: v.GetAnchorDate(), Weeks: v.GetWeeks(),
		Fallback: v.GetFallbackUserIds(),
		Exceptions: contract.Map(v.GetExceptions(), func(i *v1.OnCallInterval) biz.Period {
			return biz.Period{
				Start: contract.Time(i.GetStartTime()),
				End:   contract.Time(i.GetEndTime()), UserIDs: i.GetUserIds(),
			}
		}),
		Shifts: contract.Map(v.GetShifts(), func(p *v1.OnCallShift) biz.Shift {
			return biz.Shift{
				Slot: biz.Slot{Weekday: p.GetWeekday(), StartMinute: p.GetStartMinute(), EndMinute: p.GetEndMinute()},
				Week: p.GetWeek(), UserIDs: p.GetUserIds(),
			}
		}),
	}
	return biz.Definition{DisplayName: v.GetDisplayName(), Roster: s}
}
