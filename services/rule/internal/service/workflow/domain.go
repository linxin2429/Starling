package workflow

import (
	"context"
	"crypto/sha256"
	"strings"

	"buf.build/go/protovalidate"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

func domain(d *mq.Delivery, source, kind, event string) (*eventv1.DomainEvent, error) {
	var m eventv1.DomainEvent
	if d.Unmarshal(&m) != nil || !wire.Domain(&m, source, kind, event) ||
		d.Subject != mq.DomainSubject(source, kind, event) ||
		!envelope(&d.Message, source, m.GetTenantId(), m.GetId(), m.GetOccurTime().AsTime()) {
		return nil, invalid()
	}
	return &m, nil
}

func (s *Ingress) alarm(ctx context.Context, d *mq.Delivery) error {
	if d.Type() != "iot.alarm.instance.changed.v1" {
		return s.skip(ctx)
	}
	m, err := domain(d, "alarm", "instance", "changed")
	if err != nil {
		return err
	}
	in, err := wire.Alarm(m, d.Data)
	if err != nil {
		return err
	}
	return s.Engine.AcceptChange(ctx, in)
}

func (s *Ingress) notify(ctx context.Context, d *mq.Delivery) error {
	if d.Type() != "iot.notify.delivery.changed.v1" {
		return s.skip(ctx)
	}
	m, err := domain(d, "notify", "delivery", "changed")
	if err != nil {
		return err
	}
	f, known, err := wire.Feedback(m, d.Data)
	if err != nil {
		return err
	}
	if !known {
		return s.skip(ctx)
	}
	return s.Engine.Receive(ctx, f)
}

func securitySource(typ string) string {
	switch typ {
	case "iot.iam.security.sampled.v1":
		return "iam"
	case "iot.device.security.sampled.v1":
		return "device"
	case "iot.pki.security.sampled.v1":
		return "pki"
	case mq.CETypeDataSecuritySampled:
		return "data"
	default:
		return ""
	}
}

func (s *Ingress) security(ctx context.Context, d *mq.Delivery) error {
	source := securitySource(d.Type())
	if source == "" {
		return s.skip(ctx)
	}
	m, err := domain(d, source, "security", "sampled")
	if err != nil {
		return err
	}
	var p eventv1.SecuritySample
	if m.GetPayload().UnmarshalTo(&p) != nil || !trustedSample(m, &p) {
		return invalid()
	}
	in := wf.Input{
		Consumer: "rule-security", ObjectType: "PLATFORM", Digest: sha256.Sum256(d.Data),
		SecurityScope: strings.TrimPrefix(p.GetScope().String(), "SCOPE_"), SecuritySource: source,
		Envelope: ruleengine.Envelope{
			MID: m.GetId(), TenantID: m.GetTenantId(), ObjectID: p.GetSubjectId(), Source: ruleengine.Security,
			SecurityKind: strings.TrimPrefix(p.GetKind().String(), "KIND_"),
			EventTime:    p.GetWindowEnd().AsTime(), ReceiveTime: m.GetOccurTime().AsTime(),
			WindowStart: p.GetWindowStart().AsTime(), WindowEnd: p.GetWindowEnd().AsTime(),
			Complete: p.GetComplete(), Resolved: p.GetResolved(), Value: p.GetValue(), Limit: p.GetLimit(),
		},
	}
	_, err = s.Engine.Process(ctx, in)
	return err
}

func trustedSample(m *eventv1.DomainEvent, p *eventv1.SecuritySample) bool {
	if protovalidate.Validate(p) != nil || m.GetAggregateId() != p.GetSubjectId() || m.GetAggregateVersion() != 0 ||
		m.GetActor().GetId() != m.GetSource() ||
		m.GetActor().GetType() != commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE {
		return false
	}
	switch p.GetScope() {
	case eventv1.SecuritySample_SCOPE_LEAF, eventv1.SecuritySample_SCOPE_TENANT_CA:
		return m.GetSource() == "pki"
	case eventv1.SecuritySample_SCOPE_IAM:
		return m.GetSource() == "iam" && p.GetSubjectId() == m.GetTenantId()
	case eventv1.SecuritySample_SCOPE_MQTT, eventv1.SecuritySample_SCOPE_DEVICE_COUNT,
		eventv1.SecuritySample_SCOPE_REGISTRATION:
		return m.GetSource() == "device" && p.GetSubjectId() == m.GetTenantId()
	case eventv1.SecuritySample_SCOPE_QUOTA_PRODUCTS, eventv1.SecuritySample_SCOPE_QUOTA_TSL_BYTES,
		eventv1.SecuritySample_SCOPE_QUOTA_RULES, eventv1.SecuritySample_SCOPE_QUOTA_FILE_BYTES,
		eventv1.SecuritySample_SCOPE_QUOTA_FIRMWARE_BYTES, eventv1.SecuritySample_SCOPE_QUOTA_QUEUED_COMMANDS,
		eventv1.SecuritySample_SCOPE_QUOTA_CONNECTIONS, eventv1.SecuritySample_SCOPE_QUOTA_DAILY_MESSAGES:
		return m.GetSource() == "data" && p.GetSubjectId() == m.GetTenantId()
	default:
		return false
	}
}
