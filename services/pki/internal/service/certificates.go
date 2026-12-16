// Package service 将 iot.pki.v1 的资源、过滤条件和并发令牌映射到 PKI 用例。
package service

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

const collection = "deviceCertificates"

// Service 实现管理和内部方法。内部方法只注册到 gRPC。
type Service struct {
	pkiv1.UnimplementedDeviceCertificateServiceServer
	pkiv1.UnimplementedInternalServiceServer
	uc  *biz.Usecase
	clk clock.Clock
}

var (
	_ pkiv1.DeviceCertificateServiceServer = (*Service)(nil)
	_ pkiv1.InternalServiceServer          = (*Service)(nil)
)

// New 创建 PKI 传输层。
func New(uc *biz.Usecase, clk clock.Clock) *Service { return &Service{uc: uc, clk: clk} }

func toProto(c *biz.Certificate, now time.Time) *pkiv1.DeviceCertificate {
	p := &pkiv1.DeviceCertificate{
		Name: collection + "/" + c.ID.String(), Device: "devices/" + c.DeviceID.String(),
		ProductKey: c.ProductKey, DeviceName: c.DeviceName, SerialNumber: c.SerialNumber,
		FingerprintSha256: c.Fingerprint, IssuerId: c.IssuerID.String(), CertificatePem: c.PEM, CaChainPem: c.Chain,
		StartTime: timestamppb.New(c.StartTime), ExpireTime: timestamppb.New(c.ExpireTime),
		CreateTime: timestamppb.New(c.CreatedAt), UpdateTime: timestamppb.New(c.UpdatedAt), Etag: aip.Etag(c.Revision),
	}
	switch {
	case c.RevokedAt != nil:
		p.State = pkiv1.DeviceCertificate_STATE_REVOKED
		p.RevokeTime = timestamppb.New(*c.RevokedAt)
	case !now.Before(c.ExpireTime):
		p.State = pkiv1.DeviceCertificate_STATE_EXPIRED
	case !now.Before(c.StartTime):
		p.State = pkiv1.DeviceCertificate_STATE_ACTIVE
	}
	return p
}

// GetDeviceCertificate 获取证书，资源名无效与越权的外部表现一致。
func (s *Service) GetDeviceCertificate(ctx context.Context, r *pkiv1.GetDeviceCertificateRequest,
) (*pkiv1.DeviceCertificate, error) {
	id, err := aip.ParseName(r.GetName(), collection, biz.ErrNotFound)
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return toProto(c, s.clk.Now()), nil
}

func filter(s string) (*biz.Target, error) {
	conds, err := listing.ParseFilter(s, map[string]listing.FilterField{"product_key": {}, "device_name": {}})
	if err != nil || len(conds) == 0 {
		return nil, err
	}
	if len(conds) != 2 || conds[0].Field == conds[1].Field ||
		conds[0].Op != listing.OpEq || conds[1].Op != listing.OpEq {
		return nil, listing.InvalidFilter("仅支持 product_key 和 device_name 的等值组合")
	}
	if conds[0].Field == "device_name" {
		conds[0], conds[1] = conds[1], conds[0]
	}
	return &biz.Target{ProductKey: conds[0].Value, DeviceName: conds[1].Value}, nil
}

// ListDeviceCertificates 使用服务端签名的键集游标。
func (s *Service) ListDeviceCertificates(ctx context.Context, r *pkiv1.ListDeviceCertificatesRequest,
) (*pkiv1.ListDeviceCertificatesResponse, error) {
	t, err := filter(r.GetFilter())
	if err != nil {
		return nil, err
	}
	order, err := listing.ParseOrderBy(r.GetOrderBy(), "create_time")
	if err != nil {
		return nil, err
	}
	if len(order) > 1 {
		return nil, errorx.InvalidField("order_by", "只允许一个排序条件")
	}
	page, err := s.uc.List(ctx, biz.ListInput{
		Target: t, Desc: len(order) == 0 || order[0].Desc,
		Page: pagination.Request{PageSize: r.GetPageSize(), PageToken: r.GetPageToken(), Skip: r.GetSkip()},
	})
	if err != nil {
		return nil, err
	}
	out := &pkiv1.ListDeviceCertificatesResponse{NextPageToken: page.Next, TotalSize: page.Total}
	now := s.clk.Now()
	for i := range page.Certificates {
		out.DeviceCertificates = append(out.DeviceCertificates, toProto(&page.Certificates[i], now))
	}
	return out, nil
}

func requestID(s string) (uuid.UUID, error) {
	if s == "" {
		return uuid.Nil, nil
	}
	id, err := uuid.Parse(s)
	if err != nil || id.Version() != 4 || id.Variant() != uuid.RFC4122 {
		return uuid.Nil, errorx.InvalidField("request_id", "请求 ID 必须是 UUIDv4")
	}
	return id, nil
}

func issueInput(pk, dn, key string, validity *durationpb.Duration) (biz.IssueInput, error) {
	id, err := requestID(key)
	if err != nil {
		return biz.IssueInput{}, err
	}
	in := biz.IssueInput{Target: biz.Target{ProductKey: pk, DeviceName: dn}, RequestID: id}
	if validity != nil {
		if validity.CheckValid() != nil || validity.AsDuration() <= 0 {
			return biz.IssueInput{}, biz.ErrValidity
		}
		in.Validity = validity.AsDuration()
	}
	return in, nil
}

// IssueDeviceCertificate 只接受设备持有密钥的 CSR 方法。
func (s *Service) IssueDeviceCertificate(ctx context.Context, r *pkiv1.IssueDeviceCertificateRequest,
) (*pkiv1.DeviceCertificate, error) {
	in, err := issueInput(r.GetProductKey(), r.GetDeviceName(), r.GetRequestId(), r.GetValidity())
	if err != nil {
		return nil, err
	}
	in.CSR = r.GetCsrPem()
	c, _, err := s.uc.Issue(ctx, in)
	if err != nil {
		return nil, err
	}
	return toProto(c, c.CreatedAt), nil
}

// GenerateDeviceCertificate 是唯一能返回设备私钥的方法，响应之外的临时缓冲区用完清空。
func (s *Service) GenerateDeviceCertificate(ctx context.Context, r *pkiv1.GenerateDeviceCertificateRequest,
) (*pkiv1.GenerateDeviceCertificateResponse, error) {
	in, err := issueInput(r.GetProductKey(), r.GetDeviceName(), r.GetRequestId(), r.GetValidity())
	if err != nil {
		return nil, err
	}
	in.Generate = true
	c, key, err := s.uc.Issue(ctx, in)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	return &pkiv1.GenerateDeviceCertificateResponse{
		DeviceCertificate: toProto(c, c.CreatedAt),
		PrivateKeyPem:     string(key),
	}, nil
}

// RevokeDeviceCertificate 同时支持请求 etag 和网关转发的 If-Match。
func (s *Service) RevokeDeviceCertificate(ctx context.Context, r *pkiv1.RevokeDeviceCertificateRequest,
) (*pkiv1.DeviceCertificate, error) {
	id, err := aip.ParseName(r.GetName(), collection, biz.ErrNotFound)
	if err != nil {
		return nil, err
	}
	revision, err := aip.ExpectedRevision(ctx, r.GetEtag())
	if err != nil {
		return nil, err
	}
	key, err := requestID(r.GetRequestId())
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Revoke(ctx, id, revision, key)
	if err != nil {
		return nil, err
	}
	return toProto(c, s.clk.Now()), nil
}
