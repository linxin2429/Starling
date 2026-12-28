//go:build integration

package p3

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

type signalCase struct {
	source  string
	kind    eventv1.SecuritySample_Kind
	scope   eventv1.SecuritySample_Scope
	subject string
	policy  string
}

func (c *signalCase) platform() *alarmv1.AlarmPlatform {
	return &alarmv1.AlarmPlatform{
		Source: c.source, Kind: strings.TrimPrefix(c.kind.String(), "KIND_"), Scope: strings.TrimPrefix(c.scope.String(), "SCOPE_"),
	}
}

func (s *signalStack) publishPolicy(t *testing.T, c *signalCase) {
	t.Helper()
	spec := c.platform()
	p, err := s.policies.CreateAlarmPolicy(s.actor(t), &alarmv1.CreateAlarmPolicyRequest{
		RequestId: uuid.NewString(),
		AlarmPolicy: &alarmv1.AlarmPolicy{
			DisplayName: spec.GetKind() + " " + spec.GetScope(), Level: 3,
			Spec: &alarmv1.AlarmPolicySpec{Kind: alarmv1.AlarmKind_ALARM_KIND_PLATFORM, Platform: spec},
		},
	})
	require.NoError(t, err)
	_, err = s.policies.PublishAlarmPolicy(s.actor(t), &alarmv1.PublishAlarmPolicyRequest{
		Name: p.GetName(), Etag: p.GetEtag(), RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	actor := s.actor(t)
	require.EventuallyWithT(t, func(x *assert.CollectT) {
		active, e := s.policies.GetAlarmPolicy(actor, &alarmv1.GetAlarmPolicyRequest{Name: p.GetName()})
		require.NoError(x, e)
		require.Equal(x, "ACTIVE", active.GetSyncStatus(), active.GetDiagnostic())
		require.NotEmpty(x, active.GetVersionId())
		require.NotEmpty(x, active.GetBindingId())
	}, 20*time.Second, 100*time.Millisecond)
	c.policy = strings.TrimPrefix(p.GetName(), "alarmPolicies/")
}

type signalObservation struct {
	end                  time.Time
	value                int64
	incomplete, resolved bool
}

func (c *signalCase) sample(o signalObservation) *eventv1.SecuritySample {
	p := &eventv1.SecuritySample{
		Kind: c.kind, Scope: c.scope, SubjectId: c.subject, WindowEnd: timestamppb.New(o.end),
		Value: &o.value, Complete: !o.incomplete, Resolved: o.resolved,
	}
	width := time.Minute
	if c.scope == eventv1.SecuritySample_SCOPE_LEAF {
		width = 24 * time.Hour
		if o.resolved {
			p.Value = nil
		}
	}
	if c.scope == eventv1.SecuritySample_SCOPE_DEVICE_COUNT {
		width = 5 * time.Minute
		p.Limit = new(int64(100))
	}
	p.WindowStart = timestamppb.New(o.end.Add(-width))
	return p
}

func (c *signalCase) event(t *testing.T, tenant string, o signalObservation) mq.Event {
	t.Helper()
	payload, err := anypb.New(c.sample(o))
	require.NoError(t, err)
	mid, occurred := idgen.New(), o.end.Add(time.Second)
	return mq.Event{
		ID: mid, Tenant: uuid.MustParse(tenant), Time: occurred,
		Subject: mq.DomainSubject(c.source, "security", "sampled"), Type: "iot." + c.source + ".security.sampled.v1",
		Payload: &eventv1.DomainEvent{
			Id: mid.String(), Type: c.source + ".security.sampled", Source: c.source, TenantId: tenant,
			AggregateType: "security", AggregateId: c.subject, OccurTime: timestamppb.New(occurred), Payload: payload,
			Actor: &eventv1.Actor{Id: c.source, Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE},
		},
	}
}

// 每次都重投同一 MID。确认消费水位已前进后才检查快照，避免把尚未消费误判为没有触发。
func (s *signalStack) send(t *testing.T, tenant string, c *signalCase, o signalObservation) {
	t.Helper()
	ctx := t.Context()
	e := c.event(t, tenant, o)
	p := mq.NewPublisher(s.bus, mq.PublisherOptions{Service: c.source})
	ack, err := p.Publish(ctx, e)
	require.NoError(t, err)
	require.Equal(t, mq.StreamDomain, ack.Stream)
	require.False(t, ack.Duplicate)
	dup, err := p.Publish(ctx, e)
	require.NoError(t, err)
	require.True(t, dup.Duplicate)
	require.Equal(t, ack.Sequence, dup.Sequence)
	cons, err := s.bus.JetStream().Consumer(ctx, mq.StreamDomain, "rule-security")
	require.NoError(t, err)
	require.EventuallyWithT(t, func(x *assert.CollectT) {
		info, err := cons.Info(ctx)
		require.NoError(x, err)
		require.GreaterOrEqual(x, info.AckFloor.Stream, ack.Sequence, "等待安全输入 %s", e.ID)
	}, 15*time.Second, 25*time.Millisecond)
	if tenant == s.tenant {
		const query = "SELECT count(id) FROM rule_input WHERE tenant_id=? AND consumer='rule-security' AND input_mid=?"
		require.Equal(t, 1, signalCount(t, s.rules, tenant, query, e.ID), "缺少已确认的样本 %s", e.ID)
	}
}

func signalCount(t *testing.T, store *db.DB, tenant, sql string, args ...any) int {
	t.Helper()
	var count int
	err := store.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
		return store.Conn(ctx).Raw(sql, append([]any{tenant}, args...)...).Row().Scan(&count)
	}, db.ReadOnly())
	require.NoError(t, err)
	return count
}

func (s *signalStack) decisions(t *testing.T, tenant string, actions int) {
	t.Helper()
	require.Equal(t, actions, signalCount(t, s.rules, tenant, "SELECT count(id) FROM rule_action WHERE tenant_id=?"))
}

func (s *signalStack) list(t *testing.T) []*alarmv1.Alarm {
	t.Helper()
	r, err := s.incidents.ListAlarms(s.actor(t), &alarmv1.ListAlarmsRequest{Platform: true, PageSize: 20})
	require.NoError(t, err)
	require.Empty(t, r.GetNextPageToken())
	return r.GetAlarms()
}

func (s *signalStack) check(
	t *testing.T, cases []signalCase, state alarmv1.AlarmState, cleared map[string]string,
) map[string]string {
	t.Helper()
	ctx := s.actor(t)
	names := make(map[string]string)
	require.EventuallyWithT(t, func(x *assert.CollectT) {
		r, err := s.incidents.ListAlarms(ctx, &alarmv1.ListAlarmsRequest{Platform: true, PageSize: 20})
		require.NoError(x, err)
		require.Empty(x, r.GetNextPageToken())
		require.Len(x, r.GetAlarms(), len(cases)+len(cleared))
		byPolicy := make(map[string]*alarmv1.Alarm)
		for _, instance := range r.GetAlarms() {
			if cleared[instance.GetPolicyId()] == instance.GetName() {
				require.Equal(x, alarmv1.AlarmState_ALARM_STATE_CLEARED, instance.GetState())
				require.Equal(x, "AUTO", instance.GetClearMode())
				continue
			}
			require.NotContains(x, byPolicy, instance.GetPolicyId())
			byPolicy[instance.GetPolicyId()] = instance
		}
		for i := range cases {
			c := &cases[i]
			a := byPolicy[c.policy]
			require.NotNil(x, a)
			require.Equal(x, state, a.GetState(), c.scope.String())
			require.Equal(x, int64(1), a.GetHitCount())
			obj := a.GetObject().GetPlatform()
			require.Equal(x, c.subject, obj.GetSubjectId())
			require.Equal(x, c.source, obj.GetSource())
			require.Equal(x, c.platform().GetKind(), obj.GetKind())
			require.Equal(x, c.platform().GetScope(), obj.GetScope())
			if state == alarmv1.AlarmState_ALARM_STATE_CLEARED {
				require.Equal(x, "AUTO", a.GetClearMode())
				require.NotNil(x, a.GetClearTime())
			} else {
				require.Nil(x, a.GetClearTime())
			}
			names[c.policy] = a.GetName()
		}
	}, 25*time.Second, 100*time.Millisecond)
	return names
}

func (s *signalStack) expectUnknown(t *testing.T, base time.Time) {
	t.Helper()
	unknown := idgen.NewString()
	c := &signalCase{
		source: "iam", kind: eventv1.SecuritySample_KIND_AUTH_FAILURE,
		scope: eventv1.SecuritySample_SCOPE_IAM, subject: unknown,
	}
	for i := range 2 {
		s.send(t, unknown, c, signalObservation{end: base.Add(time.Duration(i) * time.Minute), value: 51})
	}
	s.decisions(t, unknown, 0)
	const query = "SELECT count(id) FROM rule_input WHERE tenant_id=? AND consumer='rule-security'"
	require.Zero(t, signalCount(t, s.rules, unknown, query))
	require.Zero(t, signalCount(t, s.alarms, unknown, "SELECT count(id) FROM alarm_instance WHERE tenant_id=?"))
}

// 首个高水位重复两次，不能与自身凑成连续超限。配额与证书在临界值前均不触发。
func (s *signalStack) raise(t *testing.T, cases []signalCase, base time.Time) {
	t.Helper()
	for i, high := range []int64{50, 50, 20, 89, 30*86400 + 1} {
		for range 2 {
			s.send(t, s.tenant, &cases[i], signalObservation{end: base, value: high})
		}
	}
	s.decisions(t, s.tenant, 0)
	require.Empty(t, s.list(t))
	for i, high := range []int64{50, 50, 20, 90, 30 * 86400} {
		end := base.Add(time.Minute)
		if i == 3 {
			end = base.Add(5 * time.Minute)
		}
		s.send(t, s.tenant, &cases[i], signalObservation{end: end, value: high})
	}
	s.decisions(t, s.tenant, len(cases))
}

// 不完整样本打断连续恢复。证书已过期或未确认吊销时不恢复，配额降至 81% 时仍不恢复。
func (s *signalStack) pending(t *testing.T, cases []signalCase, base time.Time) {
	t.Helper()
	for i, low := range []int64{24, 24, 9} {
		for step := 2; step <= 6; step++ {
			s.send(t, s.tenant, &cases[i], signalObservation{
				end: base.Add(time.Duration(step) * time.Minute), value: low, incomplete: step == 4,
			})
		}
	}
	s.send(t, s.tenant, &cases[3], signalObservation{end: base.Add(10 * time.Minute), value: 80, incomplete: true})
	s.send(t, s.tenant, &cases[3], signalObservation{end: base.Add(15 * time.Minute), value: 81})
	s.send(t, s.tenant, &cases[4], signalObservation{end: base.Add(2 * time.Minute), value: -1})
	s.send(t, s.tenant, &cases[4], signalObservation{end: base.Add(3 * time.Minute), resolved: true, incomplete: true})
	s.decisions(t, s.tenant, len(cases))
}

func (s *signalStack) clear(t *testing.T, cases []signalCase, base time.Time) {
	t.Helper()
	for i, low := range []int64{24, 24, 9} {
		s.send(t, s.tenant, &cases[i], signalObservation{end: base.Add(7 * time.Minute), value: low})
	}
	s.send(t, s.tenant, &cases[3], signalObservation{end: base.Add(20 * time.Minute), value: 80})
	s.send(t, s.tenant, &cases[4], signalObservation{end: base.Add(4 * time.Minute), resolved: true})
	// 用新 MID 重放旧的高水位样本，不能重新打开刚恢复的告警。
	for i, high := range []int64{51, 51, 21, 100, -1} {
		s.send(t, s.tenant, &cases[i], signalObservation{end: base, value: high})
	}
	s.decisions(t, s.tenant, 2*len(cases))
}

func TestSecuritySignals(t *testing.T) {
	s := startSignalStack(t)
	cases := []signalCase{
		{source: "iam", kind: eventv1.SecuritySample_KIND_AUTH_FAILURE, scope: eventv1.SecuritySample_SCOPE_IAM},
		{source: "device", kind: eventv1.SecuritySample_KIND_AUTH_FAILURE, scope: eventv1.SecuritySample_SCOPE_MQTT},
		{source: "device", kind: eventv1.SecuritySample_KIND_CONNECTION_FLAP, scope: eventv1.SecuritySample_SCOPE_MQTT},
		{source: "device", kind: eventv1.SecuritySample_KIND_QUOTA_NEAR_LIMIT, scope: eventv1.SecuritySample_SCOPE_DEVICE_COUNT},
		{source: "pki", kind: eventv1.SecuritySample_KIND_CERT_EXPIRING, scope: eventv1.SecuritySample_SCOPE_LEAF},
	}
	for i := range cases {
		cases[i].subject = s.tenant
		if cases[i].source == "pki" {
			cases[i].subject = idgen.NewString()
		}
		s.publishPolicy(t, &cases[i])
	}
	base := s.now.Now().UTC().Truncate(5 * time.Minute).Add(10 * time.Minute)
	s.now.offset.Store(int64(40 * time.Minute))
	s.expectUnknown(t, base)
	s.raise(t, cases, base)
	names := s.check(t, cases, alarmv1.AlarmState_ALARM_STATE_FIRING, nil)
	s.pending(t, cases, base)
	require.Equal(t, names, s.check(t, cases, alarmv1.AlarmState_ALARM_STATE_FIRING, nil))
	s.clear(t, cases, base)
	require.Equal(t, names, s.check(t, cases, alarmv1.AlarmState_ALARM_STATE_CLEARED, nil))

	// 同一租户恢复后再越界，须另开新实例。叶证书吊销后只有另一张证书可参与新告警。
	cases[4].subject = idgen.NewString()
	for i, high := range []int64{50, 50, 20, 90, -1} {
		if i < 3 {
			s.send(t, s.tenant, &cases[i], signalObservation{end: base.Add(24 * time.Minute), value: high})
		}
		s.send(t, s.tenant, &cases[i], signalObservation{end: base.Add(25 * time.Minute), value: high})
	}
	s.decisions(t, s.tenant, 3*len(cases))
	s.check(t, cases, alarmv1.AlarmState_ALARM_STATE_FIRING, names)
}
