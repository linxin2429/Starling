package nodecontrol

import (
	"context"
	"errors"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

const (
	deviceRevoked      = "iot.device.device.access_revoked.v1"
	certificateRevoked = "iot.pki.certificate.revoked.v1"
	tenantDisabled     = "iot.iam.tenant.disabled.v1"
	tenantEnabled      = "iot.iam.tenant.enabled.v1"
)

var fingerprint = regexp.MustCompile(`^[0-9a-f]{64}$`)

// domainEvent 只接受对应领域、主题和租户一致的事件。校验失败使用稳定错误，避免将原始消息写入诊断信息。
func domainEvent(m *mq.Message, source, aggregate string, payload proto.Message) (*eventv1.DomainEvent, error) {
	eventType := strings.TrimSuffix(strings.TrimPrefix(m.Type(), "iot."), ".v1")
	if m.Subject != "dom."+eventType || m.Tenant() == uuid.Nil ||
		!validHeaders(m, m.Type(), source, m.Tenant().String(), true) {
		return nil, mq.Permanent(errors.New("领域事件主题或消息头无效"))
	}
	ev, err := broadcast.DecodeDomainEvent(m, m.Type(), payload)
	if err != nil || ev.Id != m.ID() || ev.Type != eventType || ev.Source != source ||
		ev.AggregateType != aggregate || parseID(ev.AggregateId) == uuid.Nil || ev.AggregateVersion <= 0 ||
		!ev.OccurTime.IsValid() || ev.OccurTime.AsTime().UnixMilli() != m.Time().UnixMilli() {
		return nil, mq.Permanent(errors.New("领域事件信封无效或载荷类型不符"))
	}
	return ev, nil
}

func (d *Domain) deviceRevoked(ctx context.Context, msg *mq.Delivery) error {
	var p devicev1.DeviceAccessRevokedPayload
	ev, err := domainEvent(&msg.Message, "device", "device", &p)
	if err != nil {
		return err
	}
	device := biz.Device{
		TenantID: msg.Tenant(), DeviceID: parseID(p.DeviceId), ProductID: parseID(p.ProductId),
		Key:      biz.Key{ProductKey: p.ProductKey, DeviceName: p.DeviceName},
		Revision: p.Revision, CredentialRevision: p.CredentialRevision,
	}
	key, err := biz.ParseKey(device.ClientID())
	if err != nil || key != device.Key || device.ProductID == uuid.Nil || p.DeviceId != ev.AggregateId ||
		p.Revision != ev.AggregateVersion || p.CredentialRevision <= 0 {
		return mq.Permanent(errors.New("设备吊销身份或版本无效"))
	}
	var reason biz.Reason
	switch p.Reason {
	case devicev1.DeviceAccessRevokedPayload_REASON_DISABLED:
		reason = biz.Disabled
	case devicev1.DeviceAccessRevokedPayload_REASON_CREDENTIAL_RESET:
		reason = biz.AccessReset
	case devicev1.DeviceAccessRevokedPayload_REASON_DELETED:
		reason = biz.Deleted
	case devicev1.DeviceAccessRevokedPayload_REASON_TOPO_REMOVED:
		reason = biz.TopoRemoved
	default:
		return mq.Permanent(errors.New("设备吊销原因无效"))
	}
	return d.receiver.RevokeDevice(ctx, device, reason)
}

func (d *Domain) certificateRevoked(ctx context.Context, msg *mq.Delivery) error {
	var p pkiv1.CertificateRevokedPayload
	ev, err := domainEvent(&msg.Message, "pki", "certificate", &p)
	if err != nil {
		return err
	}
	device := parseID(p.DeviceId)
	if ev.AggregateId != p.CertificateId || device == uuid.Nil || parseID(p.IssuerId) == uuid.Nil ||
		!fingerprint.MatchString(p.FingerprintSha256) || !p.RevokeTime.IsValid() {
		return mq.Permanent(errors.New("证书吊销身份、指纹或吊销时间无效"))
	}
	return d.receiver.RevokeCertificate(ctx, msg.Tenant(), device, p.FingerprintSha256, p.IssuerId)
}

func (d *Domain) tenantState(ctx context.Context, msg *mq.Delivery) error {
	var p iamv1.TenantStateChangedPayload
	ev, err := domainEvent(&msg.Message, "iam", "tenant", &p)
	if err != nil {
		return err
	}
	if ev.AggregateId != ev.TenantId || p.Disabled != (msg.Type() == tenantDisabled) || !p.ChangeTime.IsValid() {
		return mq.Permanent(errors.New("租户状态事件身份、状态或变更时间无效"))
	}
	return d.tenants.Apply(ctx, biz.Tenant{ID: msg.Tenant(), Enabled: !p.Disabled, Version: ev.AggregateVersion})
}
