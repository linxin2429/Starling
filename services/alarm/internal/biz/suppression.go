package biz

import (
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
)

// Match 固化一次处置命中的实际规则修订和边界。受限查询隐藏关联标识。
type Match struct {
	Reason, ReferenceID string
	Revision            int64
	End                 time.Time
}

func (r Controls) forIncident(i Incident, at time.Time) (Holds, error) {
	h := r.Base
	if slices.Contains(r.Children, i.Object.DeviceID) {
		h.Parent, h.Uncertain = r.Parent, r.Uncertain
	}
	if h.Parent || h.Uncertain {
		reason := Inhibited
		if h.Uncertain {
			reason = UnknownParent
		}
		h.Matches = append(h.Matches, Match{Reason: reason, ReferenceID: r.ParentPolicyID, Revision: r.ParentRevision})
	}
	for idx := range r.Quiet {
		q := &r.Quiet[idx]
		active, err := q.Matches(at, i.PolicyID, i.Object.DeviceID, i.Level)
		if err != nil {
			return h, err
		}
		if !active {
			continue
		}
		end, err := q.matchEnd(at)
		if err != nil {
			return h, err
		}
		h.Quiet = true
		h.Matches = append(h.Matches, Match{Reason: Silenced, ReferenceID: q.ID, Revision: q.Revision, End: end})
	}
	return h, nil
}

// 从绝对时间向前推进，在时区切换点重新计算本地分钟，避免跳时和回拨延长静默。
func (q Quiet) matchEnd(at time.Time) (time.Time, error) {
	if q.Weekly == nil {
		return q.End, nil
	}
	loc, err := cronexpr.Location(q.Weekly.TimeZone, q.Weekly.TZDB)
	if err != nil {
		return time.Time{}, ErrSchedule.WithCause(err)
	}
	start := (int(q.Weekly.Weekday)-1)*dayMinutes + int(q.Weekly.StartMinute)
	for at.Before(q.End) {
		local := at.In(loc)
		minutes := weekday(local)*dayMinutes + local.Hour()*60 + local.Minute()
		remaining := q.Weekly.length() - (minutes-start+7*dayMinutes)%(7*dayMinutes)
		if remaining <= 0 {
			return at, nil
		}
		end := at.Truncate(time.Minute).Add(time.Duration(remaining) * time.Minute)
		_, boundary := local.ZoneBounds()
		if boundary.IsZero() || boundary.After(end) || !boundary.After(at) {
			return minTime(end, q.End), nil
		}
		at = boundary.UTC()
	}
	return q.End, nil
}

func (c *Candidate) updateUncertainty(h *Holds, now time.Time) {
	switch {
	case !h.Uncertain:
		c.UncertainSince = time.Time{}
	case c.UncertainSince.IsZero():
		c.UncertainSince = now
	case now.Sub(c.UncertainSince) >= 30*time.Second:
		h.Uncertain = false
	}
}

func (h Holds) next(now, since time.Time) time.Time {
	when := now.Add(30 * time.Second)
	if h.Uncertain && !since.IsZero() {
		when = minTime(when, since.Add(30*time.Second))
	}
	for i := range h.Matches {
		if end := h.Matches[i].End; end.After(now) {
			when = minTime(when, end)
		}
	}
	return when
}

func (e *Engine) postpone(ctx context.Context, s selection, p *Participant, h Holds,
	reason string, wait bool, now time.Time,
) error {
	i, c := &p.Incident, &p.Candidate
	changed := c.Disposition != reason || !slices.Equal(c.Matches, h.Matches)
	c.Disposition, c.Matches = reason, h.Matches
	c.BucketID, c.RecheckAt = "", time.Time{}
	if wait {
		c.RecheckAt = h.next(now, c.UncertainSince)
		if s.bucket.ID != "" {
			if err := e.schedule(ctx, Dispatch, c.ID, 1, c.RecheckAt); err != nil {
				return err
			}
		}
	}
	if changed {
		if i.IsActive() && i.Stage == c.Stage && i.Disposition != reason {
			i.Disposition = reason
			i.DisplayRevision++
			i.UpdatedAt = maxTime(i.UpdatedAt, now)
			if err := e.Store.SaveIncident(ctx, *i, DecisionChanged); err != nil {
				return err
			}
		}
		rec := i.record(now, "system:alarm", DecisionChanged, reason)
		rec.Disposition, rec.Stage, rec.RecheckAt, rec.Matches = reason, c.Stage, c.RecheckAt, h.Matches
		if err := e.Store.AddRecord(ctx, rec); err != nil {
			return err
		}
	}
	return e.Store.SaveCandidate(ctx, *c, false)
}

func (e *Engine) resumeCandidate(ctx context.Context, s selection, p *Participant,
	pushes *[]Change, now time.Time,
) (bool, error) {
	i, c := &p.Incident, &p.Candidate
	i.Disposition = Allowed
	i.Revision++
	i.DisplayRevision++
	i.UpdatedAt = maxTime(i.UpdatedAt, now)
	rec := i.record(now, "system:alarm", Resumed, "SUPPRESSION_ENDED")
	rec.Matches = c.Matches
	*pushes = append(*pushes, Change{Incident: *i, Record: rec, Display: true, Control: true})
	if err := e.Store.SaveIncident(ctx, *i, Resumed); err != nil {
		return false, err
	}
	if err := e.Store.AddRecord(ctx, rec); err != nil {
		return false, err
	}
	if c.Stage > FirstStage && !c.EscalationRecorded {
		if err := e.Store.AddRecord(ctx, i.record(now, "system:alarm", Escalated, Resumed)); err != nil {
			return false, err
		}
		c.EscalationRecorded = true
	}
	c.OccurredAt, c.EligibleAt, c.RecheckAt = now, now, time.Time{}
	if s.v.Definition.Storm != nil || c.Route.ID == "" {
		if err := e.place(ctx, c, s.v.Definition, now); err != nil {
			return false, err
		}
		return false, e.Store.SaveCandidate(ctx, *c, false)
	}
	return true, e.Store.SaveCandidate(ctx, *c, false)
}
