package biz_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
	"github.com/linxin2429/Starling/services/pki/internal/biz/mock"
)

type deps struct {
	uc               *biz.Usecase
	tx               *mock.MockTransactor
	repo             *mock.MockRepository
	ca               *mock.MockAuthority
	devices          *mock.MockDevices
	limiter          *mock.MockLimiter
	journal          *mock.MockJournal
	clk              *clock.Fake
	tenant, deviceID uuid.UUID
	p                principal.Principal
	target           biz.Target
}

func testUsecase(t *testing.T) *deps {
	t.Helper()
	ctrl := gomock.NewController(t)
	d := &deps{
		tx: mock.NewMockTransactor(ctrl), repo: mock.NewMockRepository(ctrl),
		ca: mock.NewMockAuthority(ctrl), devices: mock.NewMockDevices(ctrl),
		limiter: mock.NewMockLimiter(ctrl), journal: mock.NewMockJournal(ctrl),
		clk: clock.NewFake(time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC)), tenant: idgen.New(), deviceID: idgen.New(),
		target: biz.Target{ProductKey: "a1B2c3D4e5F", DeviceName: "pump-001"},
	}
	d.p = principal.Principal{
		ID: idgen.NewString(), Type: principal.TypeUser, TenantID: d.tenant.String(),
		DataScope: principal.ScopeAll,
	}
	pager, err := pagination.NewPager(strings.Repeat("k", 32), "")
	require.NoError(t, err)
	d.uc = biz.New(biz.Dependencies{
		Tx: d.tx, Repo: d.repo, Limiter: d.limiter, CA: d.ca, Devices: d.devices,
		Journal: d.journal, Clock: d.clk, IDs: idgen.V7{}, Pager: pager.Codec(), DefaultValidity: 90 * 24 * time.Hour,
	})
	run := func(ctx context.Context, _ uuid.UUID, f func(context.Context) error) error { return f(ctx) }
	d.tx.EXPECT().InTx(gomock.Any(), d.tenant, gomock.Any()).DoAndReturn(run).AnyTimes()
	d.tx.EXPECT().InSnapshot(gomock.Any(), d.tenant, gomock.Any()).DoAndReturn(run).AnyTimes()
	return d
}

func (d *deps) ctx(t *testing.T) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &d.p)
}

func (d *deps) visible() {
	d.limiter.EXPECT().Allow(gomock.Any(), d.tenant)
	d.devices.EXPECT().Resolve(gomock.Any(), biz.Caller{
		TenantID: d.tenant, Creator: "user:" + d.p.ID,
		Scope: d.p.DataScope, OrgIDs: d.p.OrgIDs,
	}, d.target).Return(biz.Identity{ID: d.deviceID}, nil)
}

func TestIssueBoundaries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		modify func(*principal.Principal, *biz.IssueInput)
		want   error
	}{
		{"no principal ID", func(p *principal.Principal, _ *biz.IssueInput) { p.ID = "" }, biz.ErrDenied},
		{"missing tenant", func(p *principal.Principal, _ *biz.IssueInput) { p.TenantID = "" }, biz.ErrDenied},
		{"delegated", func(p *principal.Principal, _ *biz.IssueInput) { p.HomeTenantID = idgen.NewString() }, biz.ErrDenied},
		{"application", func(p *principal.Principal, _ *biz.IssueInput) { p.Type = principal.TypeApp }, biz.ErrDenied},
		{"unexpected CSR", func(_ *principal.Principal, i *biz.IssueInput) { i.CSR = "x" }, biz.ErrCSR},
		{"missing CSR", func(_ *principal.Principal, i *biz.IssueInput) { i.Generate = false }, biz.ErrCSR},
		{"short", func(_ *principal.Principal, i *biz.IssueInput) { i.Validity = time.Minute }, biz.ErrValidity},
		{"long", func(_ *principal.Principal, i *biz.IssueInput) { i.Validity = 366 * 24 * time.Hour }, biz.ErrValidity},
		{"name", func(_ *principal.Principal, i *biz.IssueInput) { i.DeviceName = "bad" }, errorx.InvalidField("device_name", "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := testUsecase(t)
			input := biz.IssueInput{Target: d.target, Generate: true}
			tc.modify(&d.p, &input)
			c, k, err := d.uc.Issue(d.ctx(t), input)
			require.ErrorIs(t, err, tc.want)
			assert.Nil(t, c)
			assert.Empty(t, k)
		})
	}
}

func TestIssueRefusesWithoutIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		id        biz.Identity
		err, want error
	}{
		{"dependency", biz.Identity{}, biz.ErrUnavailable, biz.ErrUnavailable},
		{"empty ID", biz.Identity{}, nil, biz.ErrUnavailable},
		{"disabled", biz.Identity{ID: idgen.New(), Disabled: true}, nil, biz.ErrDisabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := testUsecase(t)
			d.limiter.EXPECT().Allow(gomock.Any(), d.tenant)
			d.devices.EXPECT().Resolve(gomock.Any(), gomock.Any(), d.target).Return(tc.id, tc.err)
			_, _, err := d.uc.Issue(d.ctx(t), biz.IssueInput{Target: d.target, CSR: "test"})
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestIssueThenReplay(t *testing.T) {
	t.Parallel()
	d := testUsecase(t)
	d.p.DataScope = principal.ScopeCustom
	d.p.OrgIDs = []string{idgen.NewString()}
	ctx := d.ctx(t)
	in := biz.IssueInput{Target: d.target, CSR: "request", RequestID: uuid.New()}
	d.visible()
	d.repo.EXPECT().Lookup(ctx, gomock.Any(), false).Return(uuid.Nil, nil)
	d.repo.EXPECT().Lookup(ctx, gomock.Any(), true).Return(uuid.Nil, nil)
	normalized := in
	normalized.Validity = 90 * 24 * time.Hour
	d.ca.EXPECT().Sign(ctx, normalized, d.clk.Now()).Return(&biz.Certificate{PEM: "leaf"}, nil, nil)
	d.repo.EXPECT().Insert(ctx, gomock.Any(), "user:"+d.p.ID)
	d.journal.EXPECT().Record(ctx, "issued", gomock.Any())
	d.repo.EXPECT().Remember(ctx, gomock.Any(), gomock.Any())
	c, key, err := d.uc.Issue(ctx, in)
	require.NoError(t, err)
	require.Nil(t, key)
	require.Equal(t, d.deviceID, c.DeviceID)
	require.Equal(t, d.tenant, c.TenantID)
	require.Equal(t, int64(1), c.Revision)
	d.visible()
	d.repo.EXPECT().Lookup(ctx, gomock.Any(), false).Return(c.ID, nil)
	revoked := *c
	revoked.RevokedAt = new(d.clk.Now())
	revoked.Revision = 2
	d.repo.EXPECT().Get(ctx, d.tenant, c.ID, false).Return(&revoked, nil)
	replay, key, err := d.uc.Issue(ctx, in)
	require.NoError(t, err)
	assert.Nil(t, key)
	assert.Equal(t, c, replay)
}

func TestGenerateDoesNotLeakOnRollback(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"sign", "insert", "journal", "request", "race", "replay", "ok"} {
		t.Run(mode, func(t *testing.T) {
			d := testUsecase(t)
			ctx := d.ctx(t)
			in := biz.IssueInput{Target: d.target, Validity: time.Hour, Generate: true, RequestID: uuid.New()}
			d.visible()
			if mode == "replay" {
				d.repo.EXPECT().Lookup(ctx, gomock.Any(), false).Return(idgen.New(), nil)
				_, key, err := d.uc.Issue(ctx, in)
				require.ErrorIs(t, err, biz.ErrConflict)
				require.Nil(t, key)
				return
			}
			d.repo.EXPECT().Lookup(ctx, gomock.Any(), false).Return(uuid.Nil, nil)
			fail := func(stage string) error {
				if mode == stage {
					return biz.ErrUnavailable
				}
				return nil
			}
			buf := []byte("ephemeral")
			d.ca.EXPECT().Sign(ctx, in, d.clk.Now()).Return(&biz.Certificate{}, buf, fail("sign"))
			d.repo.EXPECT().Lookup(ctx, gomock.Any(), true).Return(uuid.Nil, fail("race")).MaxTimes(1)
			d.repo.EXPECT().Insert(ctx, gomock.Any(), gomock.Any()).Return(fail("insert")).MaxTimes(1)
			d.journal.EXPECT().Record(ctx, "generated", gomock.Any()).Return(fail("journal")).MaxTimes(1)
			d.repo.EXPECT().Remember(ctx, gomock.Any(), gomock.Any()).Return(fail("request")).MaxTimes(1)
			c, key, err := d.uc.Issue(ctx, in)
			if mode == "ok" {
				require.NoError(t, err)
				require.NotNil(t, c)
				require.NotEmpty(t, key)
				return
			}
			require.ErrorIs(t, err, biz.ErrUnavailable)
			require.Nil(t, c)
			assert.Nil(t, key)
			assert.Equal(t, make([]byte, len(buf)), buf)
		})
	}
}
