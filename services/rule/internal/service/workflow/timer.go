package workflow

import (
	"context"
	"crypto/sha256"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

func (s *Ingress) timer(ctx context.Context, d *mq.Delivery) error {
	if d.Type() != mq.CETypeTimerFired {
		return s.skip(ctx)
	}
	var m eventv1.TimerFired
	if d.Unmarshal(&m) != nil || protovalidate.Validate(&m) != nil ||
		m.GetOwner() != "rule" || d.Subject != mq.TimerSubject("rule", m.GetKind()) ||
		!envelope(&d.Message, "scheduler", m.GetTenantId(), m.GetFireId(), m.GetFireTime().AsTime()) {
		return invalid()
	}
	if !validFire(&m) {
		return invalid()
	}
	return s.Engine.ObserveTimer(ctx, wf.TimerProof{
		TenantID: m.GetTenantId(), Kind: m.GetKind(), ID: m.GetKey(), FireID: m.GetFireId(), Generation: m.GetVersion(),
		FireAt: m.GetFireTime().AsTime(), PayloadDigest: sha256.Sum256(m.GetPayload()),
		MID: d.ID(), Digest: sha256.Sum256(d.Data), CronRevision: m.GetCronRevision(),
	})
}

func validFire(m *eventv1.TimerFired) bool {
	if m.GetVersion() < 1 {
		return false
	}
	if m.GetKind() == "cron" {
		return wire.ID(m.GetKey()) && m.GetCronRevision() > 0 && m.GetOccurrenceId() == m.GetFireId() &&
			m.GetOccurrenceSeq() == m.GetVersion()
	}
	if m.GetCronRevision() != 0 || m.GetOccurrenceId() != "" || m.GetOccurrenceSeq() != 0 {
		return false
	}
	switch m.GetKind() {
	case "wait", "delay":
		return wire.ID(m.GetKey())
	case "orphan_check":
		return len(m.GetPayload()) == 0
	default:
		return false
	}
}
