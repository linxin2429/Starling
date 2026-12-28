package biz

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// 以固定业务时钟核算附录 B 的处置结果。单线程只调用状态转换，不产生真实请求或负载。
type stormLedger struct {
	origin                                     time.Time
	d                                          Definition
	members                                    map[int][]Candidate
	instances, cleared, acknowledged, upgraded int
	hits                                       int64
}

func (l *stormLedger) eligible(t *testing.T, h Holds, i *Incident, tenant string, stage int32, at time.Time) {
	t.Helper()
	if disposition, _ := h.Decision(*i, stage); disposition != Allowed {
		return
	}
	member, ok := i.Plan(tenant, l.d, stage, at)
	require.True(t, ok)
	bucket := member.BucketAt(*l.d.Storm, at)
	start := int(bucket.Start.Sub(l.origin) / time.Second)
	l.members[start] = append(l.members[start], member)
	i.Notified = true
	if stage > 0 {
		l.upgraded++
	}
}

func (l *stormLedger) sample(t *testing.T, k *KeyState, s *Signal, i Incident, kind SignalKind, at time.Time) Incident {
	t.Helper()
	s.Kind, s.ActionID = kind, idgen.NewString()
	s.Sequence++
	mid := idgen.NewString()
	s.Cause = Cause{Mid: mid, RootMid: mid, CausationMid: mid}
	s.EventTime, s.ReceiveTime = at, at
	change, err := k.Accept(*s, i, l.d, at)
	require.NoError(t, err)
	switch change.Record.Change {
	case Raised:
		l.instances++
	case Resolved:
		l.cleared++
		l.hits += change.Incident.HitCount
		require.True(t, change.CancelTimer)
		require.Empty(t, k.ActiveAlarmID)
	case Counted:
		require.Equal(t, i.ID, change.Incident.ID)
		require.Equal(t, i.RaisedAt, change.Incident.RaisedAt)
	default:
		t.Fatalf("意外变更 %s", change.Record.Change)
	}
	return change.Incident
}

func (l *stormLedger) device(t *testing.T, index int, s Signal) {
	t.Helper()
	s.Object.DeviceID = idgen.NewString()
	k := KeyState{ID: idgen.NewString(), PolicyID: s.PolicyID, Object: s.Object}
	h := Holds{Quiet: index < 100, Parent: index >= 100 && index < 200}
	at := func(second int) time.Time { return l.origin.Add(time.Duration(second+2+index/100) * time.Second) }
	i := l.sample(t, &k, &s, Incident{}, Raise, at(0))
	target := i.NextTimer(s.TenantID, l.d.Escalations)
	require.NotNil(t, target)
	l.eligible(t, h, &i, s.TenantID, FirstStage, at(0))
	i = l.sample(t, &k, &s, i, Raise, at(20))
	if index >= 200 && index < 300 {
		op := Operation{Kind: Accepted, AlarmID: i.ID, Expected: i.Revision, Actor: "user:" + idgen.NewString()}
		ack, err := i.Handle(op, &k, Event, at(32))
		require.NoError(t, err)
		require.True(t, ack.CancelTimer)
		i = ack.Incident
		l.acknowledged++
		_, err = i.Handle(op, &k, Event, at(32))
		require.ErrorIs(t, err, ErrConflict)
	}
	due, _ := i.Advance(*target, l.d.Escalations, at(80))
	if due.Incident.ID != "" {
		i = due.Incident
		l.eligible(t, h, &i, s.TenantID, i.Stage, at(80))
	}
	duplicate, _ := i.Advance(*target, l.d.Escalations, at(80))
	require.Empty(t, duplicate.Record.ID)
	i = l.sample(t, &k, &s, i, Clear, at(140))
	l.eligible(t, h, &i, s.TenantID, ClearStage, at(140))
	next := l.sample(t, &k, &s, Incident{}, Raise, at(180))
	require.NotEqual(t, i.ID, next.ID)
	l.eligible(t, h, &next, s.TenantID, FirstStage, at(180))
	second := next.NextTimer(s.TenantID, l.d.Escalations)
	require.NotNil(t, second)
	next = l.sample(t, &k, &s, next, Clear, at(220))
	l.eligible(t, h, &next, s.TenantID, ClearStage, at(220))
	duplicate, _ = next.Advance(*second, l.d.Escalations, at(300))
	require.Empty(t, duplicate.Record.ID)
}

func TestStormAccounting(t *testing.T) {
	s, r, _ := baseSignal()
	s.Sequence, s.Evidence.Kind = 0, Event
	route := Route{ID: idgen.NewString(), Revision: 1, TTL: time.Hour}
	d := r.Definition
	d.Spec = Spec{ProductID: s.Object.ProductID, Kind: Event, ModelVersion: 1, Identifier: "raised", ClearEvent: "cleared"}
	d.Route, d.NotifyClear = route, true
	d.Storm = &Storm{Window: 20 * time.Second, Threshold: 20}
	d.Escalations = []Escalation{{Offset: 80 * time.Second, Route: route}}
	l := stormLedger{origin: s.EventTime.Truncate(d.Storm.Window), d: d, members: map[int][]Candidate{}}
	for index := range 1000 {
		l.device(t, index, s)
	}
	require.Equal(t, 2000, l.instances)
	require.Equal(t, int64(3000), l.hits)
	require.Equal(t, 100, l.acknowledged)
	require.Equal(t, 700, l.upgraded)
	require.Equal(t, 2000, l.cleared)
	require.Len(t, l.members, 5)
	seen := map[string]bool{}
	var references int64
	for start, n := range map[int]int{0: 800, 80: 700, 140: 800, 180: 800, 220: 800} {
		rows := l.members[start]
		require.Len(t, rows, n)
		bucket := rows[0].BucketAt(*d.Storm, rows[0].EligibleAt)
		for j := range rows {
			rows[j].BucketID = bucket.ID
		}
		groups := bucket.Groups(rows)
		require.Len(t, groups, 1)
		notice, err := FormNotification(groups[0], bucket, bucket.Due)
		require.NoError(t, err)
		require.Equal(t, int64(n), notice.Count)
		require.Equal(t, bucket.Due, notice.OccurredAt)
		references += notice.Count
		seen[notice.ID] = true
	}
	require.Len(t, seen, 5)
	require.Equal(t, int64(3900), references)
}
