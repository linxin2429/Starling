package data

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

type registrationProduct struct {
	request  *productv1.VerifyProductSignatureRequest
	response *productv1.VerifyProductSignatureResponse
	err      error
}

func (p *registrationProduct) VerifyProductSignature(_ context.Context, req *productv1.VerifyProductSignatureRequest,
) (*productv1.VerifyProductSignatureResponse, error) {
	p.request = req
	return p.response, p.err
}

func TestRegistrationVerifier(t *testing.T) {
	t.Parallel()
	tenant, product := idgen.New(), idgen.New()
	request := &productv1.VerifyProductSignatureRequest{
		ProductKey: "a1B2c3D4e5F", DeviceName: "dev:0002", Et: "001893456000", Nonce: "012345_-", Signature: strings.Repeat("b", 64),
	}
	proof := biz.RegistrationProof{
		ProductKey: request.GetProductKey(), DeviceName: request.GetDeviceName(),
		ExpireTime: request.GetEt(), Nonce: request.GetNonce(), Signature: request.GetSignature(),
	}
	response := &productv1.VerifyProductSignatureResponse{
		Valid: true, TenantId: tenant.String(), ProductId: product.String(),
		DynamicRegistration: &productv1.DynamicRegistration{Enabled: true},
	}
	for _, tc := range []struct {
		name      string
		response  *productv1.VerifyProductSignatureResponse
		err, want error
	}{
		{"success", response, nil, nil},
		{"invalid", &productv1.VerifyProductSignatureResponse{}, nil, biz.ErrDeviceRegistrationSignatureInvalid},
		{"disabled", nil, errorx.FailedPrecondition("PRODUCT_DYNAMIC_REGISTRATION_DISABLED", "未启用"), biz.ErrDeviceRegistrationNotAllowed},
		{"malformed", nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "格式错误"), biz.ErrDeviceRegistrationSignatureInvalid},
		{"unavailable", nil, biz.ErrUnavailable, biz.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &registrationProduct{response: tc.response, err: tc.err}
			got, err := NewRegistrationVerifier(p).VerifyRegistration(t.Context(), proof)
			require.True(t, proto.Equal(request, p.request))
			require.ErrorIs(t, err, tc.want)
			if tc.want == nil {
				require.Equal(t, biz.RegistrationIdentity{TenantID: tenant, ProductID: product}, got)
			} else {
				require.Zero(t, got)
			}
		})
	}
	for _, change := range []func(*productv1.VerifyProductSignatureResponse){
		func(r *productv1.VerifyProductSignatureResponse) { r.TenantId = "" },
		func(r *productv1.VerifyProductSignatureResponse) {
			r.ProductId = "00000000-0000-0000-0000-000000000000"
		},
		func(r *productv1.VerifyProductSignatureResponse) { r.DynamicRegistration = nil },
	} {
		r := proto.CloneOf(response)
		change(r)
		got, err := NewRegistrationVerifier(&registrationProduct{response: r}).VerifyRegistration(t.Context(), proof)
		require.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
		require.Zero(t, got)
	}
}

func TestRegistrationGuardWithoutClient(t *testing.T) {
	t.Parallel()
	_, err := NewRegistrationGuard(&cache.Client{}, ratelimit.PerMinute(5), ratelimit.PerSecond(10))
	require.ErrorContains(t, err, "Valkey")
}
