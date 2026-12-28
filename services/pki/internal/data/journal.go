package data

import (
	"context"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

func newJournal(clk clock.Clock) (*audit.Recorder, *outbox.Writer, error) {
	w := outbox.NewWriter(outbox.WriterOptions{Service: biz.ServiceName, Clock: clk, IDs: idgen.V7{}})
	rec, err := audit.NewRecorder(biz.ServiceName, w, audit.WithClock(clk))
	if err != nil {
		return nil, nil, err
	}
	return rec, w, nil
}

// Record 使用独立的公开摘要。事件只在首次吊销时写入同一事务。
func (s *Store) Record(ctx context.Context, action string, c *biz.Certificate) error {
	tx, err := s.tx(ctx, c.TenantID)
	if err != nil {
		return err
	}
	summary := &pkiv1.CertificateAuditSummary{
		CertificateId: c.ID.String(), DeviceId: c.DeviceID.String(),
		IssuerId: c.IssuerID.String(), FingerprintSha256: c.Fingerprint, Revoked: c.RevokedAt != nil,
	}
	e := audit.Entry{
		TenantID: c.TenantID.String(), Entity: "certificate", Action: action,
		ResourceType: "pki.iot/DeviceCertificate", ResourceName: "deviceCertificates/" + c.ID.String(), New: summary,
	}
	if c.RevokedAt != nil {
		e.Old = &pkiv1.CertificateAuditSummary{
			CertificateId: c.ID.String(), DeviceId: c.DeviceID.String(),
			IssuerId: c.IssuerID.String(), FingerprintSha256: c.Fingerprint,
		}
	}
	if err := s.audit.Record(ctx, tx, e); err != nil {
		return fmt.Errorf("pki: 写入证书审计: %w", err)
	}
	if c.RevokedAt == nil {
		return nil
	}
	p, ok := principal.From(ctx)
	if !ok {
		return biz.ErrDenied
	}
	payload, err := anypb.New(&pkiv1.CertificateRevokedPayload{
		CertificateId: c.ID.String(), DeviceId: c.DeviceID.String(), FingerprintSha256: c.Fingerprint,
		IssuerId: c.IssuerID.String(), RevokeTime: timestamppb.New(*c.RevokedAt),
	})
	if err != nil {
		return fmt.Errorf("pki: 打包吊销载荷: %w", err)
	}
	if err := s.resolveLeaf(ctx, tx, c.TenantID, c.ID, *c.RevokedAt); err != nil {
		return fmt.Errorf("pki: 写入原叶证书解除证据: %w", err)
	}
	id := idgen.New()
	return s.outbox.Add(ctx, tx, mq.Event{
		ID: id, Tenant: c.TenantID, Time: *c.RevokedAt,
		Subject: mq.DomainSubject(biz.ServiceName, "certificate", "revoked"),
		Type:    "iot.pki.certificate.revoked.v1",
		Payload: &eventv1.DomainEvent{
			Id: id.String(), Type: "pki.certificate.revoked", Source: biz.ServiceName, TenantId: c.TenantID.String(),
			AggregateType: "certificate", AggregateId: c.ID.String(), AggregateVersion: c.Revision,
			OccurTime: timestamppb.New(*c.RevokedAt), Payload: payload,
			Actor: &eventv1.Actor{Id: p.ID, DisplayName: p.Name, Type: commonv1.PrincipalType(p.Type)},
		},
	})
}

// platformAudit 只记录操作对象和公开计数。CRL 使用请求主体，后台作业显式指定系统身份。
func platformAudit(ctx context.Context, tx *gorm.DB, rec *audit.Recorder, action string,
	issuer uuid.UUID, system string, result int64,
) error {
	field := map[string]string{
		"imported": "generation", "crl_signed": "crl_number", "expiry_checked": "expiring_count",
	}[action]
	summary, err := structpb.NewStruct(map[string]any{field: strconv.FormatInt(result, 10)})
	if err != nil {
		return fmt.Errorf("pki: 创建审计摘要: %w", err)
	}
	e := audit.Entry{
		TenantID: audit.PlatformTenantID, Entity: "ca", Action: action, ResourceType: "pki.iot/CertificateAuthority",
		ResourceName: "certificateAuthorities/" + issuer.String(), New: summary,
	}
	if system != "" {
		e.Actor = new(audit.SystemActor(system))
		e.Method = system
	}
	return rec.Record(ctx, tx, e)
}
