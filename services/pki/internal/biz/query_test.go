package biz_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

func TestGetAccess(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		scope   principal.DataScope
		failure error
		same    bool
		want    error
	}{
		{"full", principal.ScopeAll, nil, false, nil},
		{"same", principal.ScopeOrgAndBelow, nil, true, nil},
		{"recreated", principal.ScopeSelf, nil, false, biz.ErrNotFound},
		{"gone", principal.ScopeOrg, biz.ErrDeviceNotFound, false, biz.ErrNotFound},
		{"unavailable", principal.ScopeCustom, biz.ErrUnavailable, false, biz.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := testUsecase(t)
			d.p.DataScope = tc.scope
			ctx := d.ctx(t)
			c := &biz.Certificate{ID: idgen.New(), DeviceID: d.deviceID, Target: d.target}
			d.repo.EXPECT().Get(ctx, d.tenant, c.ID, false).Return(c, nil)
			if tc.scope != principal.ScopeAll {
				device := biz.Identity{ID: idgen.New()}
				if tc.same {
					device.ID = d.deviceID
				}
				d.devices.EXPECT().Resolve(ctx, gomock.Any(), d.target).Return(device, tc.failure)
			}
			got, err := d.uc.Get(ctx, c.ID)
			if tc.want == nil {
				require.NoError(t, err)
				assert.Equal(t, c, got)
				return
			}
			require.ErrorIs(t, err, tc.want)
			assert.Nil(t, got)
		})
	}
}

func TestRevokeAndRetry(t *testing.T) {
	t.Parallel()
	d := testUsecase(t)
	ctx := d.ctx(t)
	c := &biz.Certificate{ID: idgen.New(), DeviceID: d.deviceID, Revision: 1}
	r := uuid.New()
	d.repo.EXPECT().Get(ctx, d.tenant, c.ID, false).Return(c, nil).Times(5)
	d.repo.EXPECT().Get(ctx, d.tenant, c.ID, true).Return(c, nil).Times(3)
	d.repo.EXPECT().Lookup(ctx, gomock.Any(), true).Return(uuid.Nil, nil)
	d.repo.EXPECT().Revoke(ctx, c, "user:"+d.p.ID)
	d.journal.EXPECT().Record(ctx, "revoked", c)
	d.repo.EXPECT().Remember(ctx, gomock.Any(), c.ID)
	got, err := d.uc.Revoke(ctx, c.ID, 1, r)
	require.NoError(t, err)
	require.Equal(t, int64(2), got.Revision)
	require.Equal(t, d.clk.Now(), *got.RevokedAt)
	d.clk.Advance(time.Second)
	d.repo.EXPECT().Lookup(ctx, gomock.Any(), true).Return(c.ID, nil)
	replay, err := d.uc.Revoke(ctx, c.ID, 1, r)
	require.NoError(t, err)
	assert.Equal(t, got, replay)
	unchanged, err := d.uc.Revoke(ctx, c.ID, 0, uuid.Nil)
	require.NoError(t, err)
	assert.Equal(t, got, unchanged)
	_, err = d.uc.Revoke(ctx, c.ID, 1, uuid.Nil)
	require.ErrorIs(t, err, biz.ErrConflict)
}

func TestPageUsesDeviceID(t *testing.T) {
	t.Parallel()
	d := testUsecase(t)
	d.p.DataScope = principal.ScopeOrg
	ctx := d.ctx(t)
	req := biz.ListInput{Target: &d.target, Page: pagination.Request{PageSize: 1}}
	d.devices.EXPECT().Resolve(ctx, gomock.Any(), d.target).Return(biz.Identity{ID: d.deviceID}, nil).Times(2)
	first := biz.Certificate{ID: idgen.New(), CreatedAt: d.clk.Now()}
	second := biz.Certificate{ID: idgen.New(), CreatedAt: first.CreatedAt}
	q := biz.Query{TenantID: d.tenant, DeviceID: d.deviceID, Limit: 2}
	d.repo.EXPECT().List(ctx, q).Return([]biz.Certificate{first, second}, int32(2), nil)
	page, err := d.uc.List(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []biz.Certificate{first}, page.Certificates)
	require.NotEmpty(t, page.Next)
	req.Page.PageToken = page.Next
	q.AfterTime, q.AfterID = first.CreatedAt, first.ID
	d.repo.EXPECT().List(ctx, q).Return([]biz.Certificate{second}, int32(2), nil)
	page, err = d.uc.List(ctx, req)
	require.NoError(t, err)
	assert.Empty(t, page.Next)
	assert.Equal(t, []biz.Certificate{second}, page.Certificates)
	d.devices.EXPECT().Resolve(ctx, gomock.Any(), d.target).Return(biz.Identity{ID: idgen.New()}, nil)
	_, err = d.uc.List(ctx, req)
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	d.devices.EXPECT().Resolve(ctx, gomock.Any(), d.target).Return(biz.Identity{}, biz.ErrDeviceNotFound)
	page, err = d.uc.List(ctx, req)
	require.NoError(t, err)
	assert.Empty(t, page.Certificates)
}

func TestInvalidQuery(t *testing.T) {
	t.Parallel()
	d := testUsecase(t)
	_, err := d.uc.List(t.Context(), biz.ListInput{})
	require.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	d.p.DataScope = principal.ScopeSelf
	ctx := d.ctx(t)
	_, err = d.uc.List(ctx, biz.ListInput{})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = d.uc.List(ctx, biz.ListInput{Target: &biz.Target{ProductKey: "x"}})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = d.uc.List(ctx, biz.ListInput{Page: pagination.Request{Skip: 1, PageToken: "invalid"}})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	d.p.DataScope = principal.ScopeAll
	d.repo.EXPECT().List(ctx, gomock.Any()).Return(nil, int32(0), biz.ErrUnavailable)
	_, err = d.uc.List(ctx, biz.ListInput{})
	assert.ErrorIs(t, err, biz.ErrUnavailable)
}

func TestConnectorOnly(t *testing.T) {
	t.Parallel()
	d := testUsecase(t)
	fp := strings.Repeat("e1", 32)
	_, err := d.uc.Binding(d.ctx(t), d.tenant, fp)
	require.ErrorIs(t, err, biz.ErrDenied)
	issuer := idgen.New()
	_, err = d.uc.RevocationList(d.ctx(t), issuer)
	require.ErrorIs(t, err, biz.ErrDenied)
	d.p = principal.Principal{Type: principal.TypeService, ID: "connector"}
	ctx := d.ctx(t)
	_, err = d.uc.Binding(ctx, uuid.Nil, fp)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = d.uc.Binding(ctx, d.tenant, strings.ToUpper(fp))
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	binding := &biz.Binding{IssuerID: issuer, DeviceID: d.deviceID, ID: idgen.New()}
	d.repo.EXPECT().Binding(ctx, d.tenant, fp, d.clk.Now()).Return(binding, nil)
	got, err := d.uc.Binding(ctx, d.tenant, fp)
	require.NoError(t, err)
	assert.Equal(t, binding, got)
	_, err = d.uc.RevocationList(ctx, uuid.Nil)
	require.ErrorIs(t, err, biz.ErrIssuer)
	list := &biz.CRL{Number: 1}
	d.ca.EXPECT().RevocationList(ctx, issuer).Return(list, nil)
	gotList, err := d.uc.RevocationList(ctx, issuer)
	require.NoError(t, err)
	assert.Equal(t, list, gotList)
}
