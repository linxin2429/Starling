package service

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

// ResolveCertificateBinding 只返回连接端核对身份必需的字段。
func (s *Service) ResolveCertificateBinding(ctx context.Context, r *pkiv1.ResolveCertificateBindingRequest,
) (*pkiv1.ResolveCertificateBindingResponse, error) {
	tenant, err := uuid.Parse(r.GetTenantId())
	if err != nil {
		return nil, errorx.InvalidField("tenant_id", "须为 UUID")
	}
	b, err := s.uc.Binding(ctx, tenant, r.GetFingerprintSha256())
	if err != nil {
		return nil, err
	}
	return &pkiv1.ResolveCertificateBindingResponse{
		DeviceId: b.DeviceID.String(), CertificateId: b.ID.String(),
		IssuerId: b.IssuerID.String(), ExpireTime: timestamppb.New(b.ExpireTime),
	}, nil
}

// ResolveCertificateRevocationList 只向内部调用方交付已提交的签名 DER。
func (s *Service) ResolveCertificateRevocationList(ctx context.Context,
	r *pkiv1.ResolveCertificateRevocationListRequest,
) (*pkiv1.ResolveCertificateRevocationListResponse, error) {
	issuer, err := uuid.Parse(r.GetIssuerId())
	if err != nil {
		return nil, biz.ErrIssuer
	}
	crl, err := s.uc.RevocationList(ctx, issuer)
	if err != nil {
		return nil, err
	}
	return &pkiv1.ResolveCertificateRevocationListResponse{
		IssuerId: issuer.String(), CrlDer: crl.DER,
		Number: crl.Number, ThisUpdateTime: timestamppb.New(crl.ThisUpdate),
		NextUpdateTime: timestamppb.New(crl.NextUpdate),
	}, nil
}

// RegisterMessages 注册与 PKI 领域错误对应的英文消息。
func RegisterMessages(c *errorx.Catalog) {
	c.Register(errorx.LangEnUS, map[string]string{
		biz.ErrNotFound.Reason():             "Certificate not found",
		biz.ErrDeviceNotFound.Reason():       "Device not found",
		biz.ErrDisabled.Reason():             "The device is disabled",
		biz.ErrCSR.Reason():                  "Invalid certificate signing request",
		biz.ErrValidity.Reason():             "Certificate validity exceeds the issuance policy",
		biz.ErrIssuer.Reason():               "Issuer not found",
		biz.ErrTenantCANotFound.Reason():     "Tenant CA not found",
		biz.ErrTenantCAStateInvalid.Reason(): "The tenant CA state does not allow this operation",
		biz.ErrTenantCAInvalid.Reason():      "Invalid tenant CA certificate",
		biz.ErrTenantCADuplicated.Reason():   "This CA is already registered for the tenant",
		biz.ErrVerificationFailed.Reason():   "Invalid proof of tenant CA ownership",
		biz.ErrVerificationExpired.Reason():  "The tenant CA verification code has expired",
		biz.ErrCRLInvalid.Reason():           "Invalid certificate revocation list",
		biz.ErrProductNotAllowed.Reason():    "The tenant CA does not allow this product",
		biz.ErrCertificateRevoked.Reason():   "The certificate has been revoked",
		biz.ErrCertificateBound.Reason():     "The certificate or serial number is already bound",
	})
}
