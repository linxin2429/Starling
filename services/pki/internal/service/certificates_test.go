package service

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

func TestErrorsMatchProto(t *testing.T) {
	t.Parallel()
	catalog := errorx.NewCatalog()
	RegisterMessages(catalog)
	errs := []*errorx.Error{
		biz.ErrNotFound, biz.ErrDeviceNotFound, biz.ErrDisabled, biz.ErrCSR, biz.ErrValidity, biz.ErrIssuer,
		biz.ErrTenantCANotFound, biz.ErrTenantCAStateInvalid, biz.ErrTenantCAInvalid,
		biz.ErrTenantCADuplicated, biz.ErrVerificationFailed, biz.ErrVerificationExpired,
		biz.ErrCRLInvalid, biz.ErrProductNotAllowed, biz.ErrCertificateRevoked,
		biz.ErrCertificateBound,
	}
	require.Len(t, errs, len(pkiv1.PkiErrorReason_name)-1)
	for _, e := range errs {
		n, ok := pkiv1.PkiErrorReason_value["PKI_ERROR_REASON_"+e.Reason()]
		require.True(t, ok)
		assert.Equal(t, int32(e.Code()), int32(pkiv1.PkiErrorReason(n).Code()))
		assert.NotEqual(t, e.Message(), catalog.Localize(e, errorx.LangEnUS))
	}
}

func TestCertificateState(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)
	c := biz.Certificate{
		ID: idgen.New(), DeviceID: idgen.New(), IssuerID: idgen.New(), StartTime: at,
		ExpireTime: at.Add(time.Hour), Revision: 1,
	}
	for _, tc := range []struct {
		at      time.Time
		revoked bool
		state   pkiv1.DeviceCertificate_State
	}{
		{at.Add(-time.Second), false, pkiv1.DeviceCertificate_STATE_UNSPECIFIED},
		{at, false, pkiv1.DeviceCertificate_STATE_ACTIVE},
		{c.ExpireTime, false, pkiv1.DeviceCertificate_STATE_EXPIRED},
		{c.ExpireTime, true, pkiv1.DeviceCertificate_STATE_REVOKED},
	} {
		if tc.revoked {
			c.RevokedAt = &at
			c.Revision = 2
		}
		out := toProto(&c, tc.at)
		assert.Equal(t, tc.state, out.GetState())
		assert.Equal(t, tc.revoked, out.GetRevokeTime() != nil)
		assert.Equal(t, aip.Etag(c.Revision), out.GetEtag())
	}
}

func TestFilter(t *testing.T) {
	t.Parallel()
	for _, query := range []string{
		`product_key="a1B2c3D4e5F"`,
		`device_name="pump-001" AND device_name="pump-002"`,
		`product_key!="a1B2c3D4e5F" AND device_name="pump-001"`,
		`product_key="a1B2c3D4e5F" AND device_name!="pump-001"`,
		`device_name="pump-*"`, `tenant_id="other"`, `device_name="pump-001" OR product_key=any`,
	} {
		_, err := filter(query)
		require.Error(t, err, query)
	}
	for _, query := range []string{
		`product_key="a1B2c3D4e5F" AND device_name="pump-001"`,
		`device_name="pump-001" AND product_key="a1B2c3D4e5F"`,
	} {
		target, err := filter(query)
		require.NoError(t, err)
		assert.Equal(t, &biz.Target{ProductKey: "a1B2c3D4e5F", DeviceName: "pump-001"}, target)
	}
}

func TestBadRequests(t *testing.T) {
	t.Parallel()
	s := New(biz.New(biz.Dependencies{}), clock.Real())
	ctx := t.Context()
	_, err := s.GetDeviceCertificate(ctx, &pkiv1.GetDeviceCertificateRequest{Name: "devices/" + idgen.NewString()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	for _, r := range []*pkiv1.ListDeviceCertificatesRequest{
		{OrderBy: "create_time desc,create_time"}, {Filter: "tenant_id=a"}, {OrderBy: "name"}, {},
	} {
		_, err = s.ListDeviceCertificates(ctx, r)
		require.Error(t, err)
	}
	_, err = s.GenerateDeviceCertificate(ctx, &pkiv1.GenerateDeviceCertificateRequest{RequestId: idgen.NewString()})
	require.Error(t, err)
	_, err = s.IssueDeviceCertificate(ctx, &pkiv1.IssueDeviceCertificateRequest{Validity: durationpb.New(0)})
	require.ErrorIs(t, err, biz.ErrValidity)
	name := collection + "/" + idgen.NewString()
	for _, r := range []*pkiv1.RevokeDeviceCertificateRequest{
		{Name: name, Etag: "invalid"}, {Name: "garbage"}, {Name: name, RequestId: idgen.NewString()},
	} {
		_, err = s.RevokeDeviceCertificate(ctx, r)
		require.Error(t, err)
	}
	_, err = s.ResolveCertificateBinding(ctx, &pkiv1.ResolveCertificateBindingRequest{TenantId: "no"})
	require.Error(t, err)
	_, err = s.ResolveCertificateRevocationList(ctx, &pkiv1.ResolveCertificateRevocationListRequest{IssuerId: "no"})
	require.ErrorIs(t, err, biz.ErrIssuer)
	_, err = s.ResolveCertificateRevocationList(ctx, &pkiv1.ResolveCertificateRevocationListRequest{IssuerId: idgen.NewString()})
	require.ErrorIs(t, err, biz.ErrDenied)
	key := uuid.New()
	got, err := requestID(strings.ToUpper(key.String()))
	require.NoError(t, err)
	assert.Equal(t, key, got)
}
