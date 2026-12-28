package service

import (
	"math"
	"slices"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// TestUpdateTenantCaRequestsValidate 单字段 PATCH 不要求提交创建时的不可变证书（API-113）。
func TestUpdateTenantCaRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "tenantCas/" + idgen.New().String()
	product := "products/" + idgen.New().String()
	for field, ca := range map[string]*pkiv1.TenantCa{
		"display_name": {Name: name, DisplayName: "租户 CA", Etag: "1"},
		"products":     {Name: name, Products: []string{product}, Etag: "1"},
	} {
		req := &pkiv1.UpdateTenantCaRequest{
			TenantCa: ca, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{field}},
		}
		require.NoError(t, v.Validate(req), field)
		req.UpdateMask.Paths = append(req.UpdateMask.Paths, "certificate_pem")
		require.ErrorAs(t, v.Validate(req), new(*protovalidate.ValidationError))
	}
	create := &pkiv1.CreateTenantCaRequest{TenantCa: &pkiv1.TenantCa{
		DisplayName: "租户 CA", CertificatePem: strings.Repeat("x", 16384), Products: []string{product},
	}}
	require.NoError(t, v.Validate(create))
	create.TenantCa.Products = []string{product, product}
	require.ErrorAs(t, v.Validate(create), new(*protovalidate.ValidationError))
	create.TenantCa.Products = []string{product}
	create.TenantCa.CertificatePem += "x"
	require.ErrorAs(t, v.Validate(create), new(*protovalidate.ValidationError))
}

func TestTenantCaRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	id := idgen.New().String()
	name := "tenantCas/" + id
	verify := &pkiv1.VerifyTenantCaRequest{Name: name, VerificationCertificatePem: strings.Repeat("x", 16384)}
	require.NoError(t, v.Validate(verify))
	verify.VerificationCertificatePem += "x"
	require.ErrorAs(t, v.Validate(verify), new(*protovalidate.ValidationError))

	crl := &pkiv1.ImportTenantCaCrlRequest{Name: name, Crl: make([]byte, 1<<20)}
	require.NoError(t, v.Validate(crl))
	crl.Crl = append(crl.Crl, 0)
	require.ErrorAs(t, v.Validate(crl), new(*protovalidate.ValidationError))

	list := &pkiv1.ListTenantCasRequest{Skip: 1}
	require.NoError(t, v.Validate(list))
	list.PageToken = "token"
	require.ErrorAs(t, v.Validate(list), new(*protovalidate.ValidationError))

	trust := &pkiv1.ListTrustedTenantCasRequest{PageSize: 200}
	require.NoError(t, v.Validate(trust))
	trust.PageSize++
	require.ErrorAs(t, v.Validate(trust), new(*protovalidate.ValidationError))
	trust.PageSize = 0
	trust.TenantCaIds = []string{id}
	require.NoError(t, v.Validate(trust))
	trust.PageToken = "token"
	require.ErrorAs(t, v.Validate(trust), new(*protovalidate.ValidationError))
}

func TestCertificateBindingRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	req := &pkiv1.AuthorizeCertificateProvisioningRequest{
		TenantId: idgen.New().String(), TenantCaId: idgen.New().String(), CertificateDer: make([]byte, 4096),
	}
	require.NoError(t, v.Validate(req))
	bind := &pkiv1.BindDeviceCertificateRequest{
		TenantId: req.GetTenantId(), TenantCaId: req.GetTenantCaId(), CertificateDer: req.GetCertificateDer(),
		DeviceId: idgen.New().String(), SourceIp: "192.0.2.1",
	}
	require.NoError(t, v.Validate(bind))
	req.CertificateDer = append(req.CertificateDer, 0)
	bind.CertificateDer = req.GetCertificateDer()
	require.ErrorAs(t, v.Validate(req), new(*protovalidate.ValidationError))
	require.ErrorAs(t, v.Validate(bind), new(*protovalidate.ValidationError))

	first := &pkiv1.ReportCertificateFirstUseRequest{
		TenantId: req.GetTenantId(), FingerprintSha256: strings.Repeat("a", 64),
	}
	require.NoError(t, v.Validate(first))
	batch := &pkiv1.BatchResolveCertificateBindingsRequest{TenantId: req.GetTenantId()}
	require.ErrorAs(t, v.Validate(batch), new(*protovalidate.ValidationError))
	batch.Fingerprints = slices.Repeat([]string{first.GetFingerprintSha256()}, 500)
	require.NoError(t, v.Validate(batch))
	batch.Fingerprints = append(batch.Fingerprints, first.GetFingerprintSha256())
	require.ErrorAs(t, v.Validate(batch), new(*protovalidate.ValidationError))
	first.FingerprintSha256 = strings.Repeat("A", 64)
	require.ErrorAs(t, v.Validate(first), new(*protovalidate.ValidationError))
}

// TestTrustedTenantCaPage 验证可信状态与产品标识边界，并按最宽记录核对整页小于 gRPC 的默认接收上限。
func TestTrustedTenantCaPage(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	product := &pkiv1.TrustedTenantCa_Product{
		ProductId: idgen.New().String(), ProductKey: strings.Repeat("X", 32),
	}
	ca := &pkiv1.TrustedTenantCa{
		TenantId: idgen.New().String(), TenantCaId: idgen.New().String(), State: pkiv1.TenantCa_STATE_ENABLED,
		CertificateDer: make([]byte, 8192), Revision: math.MaxInt64,
		Products: slices.Repeat([]*pkiv1.TrustedTenantCa_Product{product}, 100),
	}
	page := &pkiv1.ListTrustedTenantCasResponse{
		TrustedTenantCas: slices.Repeat([]*pkiv1.TrustedTenantCa{ca}, 200), NextPageToken: strings.Repeat("a", 2048),
	}
	require.NoError(t, v.Validate(page))
	require.Less(t, proto.Size(page), 4<<20)
	ca.State = pkiv1.TenantCa_STATE_DISABLED
	ca.Products = nil
	require.NoError(t, v.Validate(ca))
	ca.State = pkiv1.TenantCa_STATE_DELETING
	require.ErrorAs(t, v.Validate(ca), new(*protovalidate.ValidationError))
	ca.State = pkiv1.TenantCa_STATE_PENDING_VERIFICATION
	require.ErrorAs(t, v.Validate(ca), new(*protovalidate.ValidationError))
}

func TestCertificateEventValidation(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	for _, reason := range []string{"", "manual", "superseded", "device_deleted", "ca_deleted", "ca_crl"} {
		require.NoError(t, v.Validate(&pkiv1.CertificateRevokedPayload{Reason: reason}), reason)
	}
	event := &pkiv1.TenantCaChangedPayload{
		TenantCaId: idgen.New().String(), Revision: 1, Change: pkiv1.TenantCaChangedPayload_CHANGE_ENABLED,
	}
	require.NoError(t, v.Validate(event))
	event.Change = pkiv1.TenantCaChangedPayload_CHANGE_UNSPECIFIED
	require.ErrorAs(t, v.Validate(event), new(*protovalidate.ValidationError))
}
