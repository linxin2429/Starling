//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func newControl(t *testing.T, d *testutil.DB, tenant uuid.UUID) (context.Context, *pg.Control, grant.Snapshot) {
	t.Helper()
	c := clock.Real()
	rec, err := audit.NewRecorder("data", outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: c}),
		audit.WithClock(c))
	require.NoError(t, err)
	ctl := &pg.Control{
		Evidence: pg.Evidence{DB: d.App, Clock: c}, Audit: rec, Platform: d.Platform,
		MaxPolicies: 1, MaxSeries: 10,
	}
	g := grant.Snapshot{
		ID: idgen.New(), TenantID: tenant, Type: principal.TypeUser, UV: 1, PV: 2,
		Scope:  query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true, OrgTreeVersion: 1},
		Epochs: grant.Epochs{Tenant: 1, Principal: 2, Grant: 3}, Permissions: []string{
			grant.Property,
			grant.Device,
		},
	}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		TenantID: tenant.String(),
		ID:       g.ID.String(), Type: g.Type,
	})
	return ctx, ctl, g
}

func policyInput(t *testing.T, g grant.Snapshot, pid uuid.UUID, enabled bool) rollup.Input {
	t.Helper()
	c := rollup.Change{ProductID: pid, Paths: []string{"p"}, SetEnabled: true, ReplacePaths: true, Enabled: enabled}
	r, err := grant.NewRequest(g, "create_policy", uuid.New(), c)
	require.NoError(t, err)
	return rollup.Input{Change: c, Request: r, Grant: g, Key: "prod01"}
}

func testPolicy(t *testing.T, d *testutil.DB) {
	ctx, c, g := newControl(t, d, idgen.New())
	in := policyInput(t, g, idgen.New(), true)
	p, err := c.ChangePolicy(ctx, in)
	require.NoError(t, err)
	require.Equal(t, rollup.Enabling, p.State)
	again, err := c.ChangePolicy(ctx, in)
	require.NoError(t, err)
	require.Equal(t, p, again)
	other := in
	other.Request.Digest[0]++
	_, err = c.ChangePolicy(ctx, other)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	_, err = c.ChangePolicy(ctx, policyInput(t, g, idgen.New(), true))
	require.ErrorIs(t, err, biz.ErrQuotaExceeded)
	_, err = c.ChangePolicy(ctx, policyInput(t, g, in.ProductID, false))
	require.ErrorIs(t, err, biz.ErrRollupPolicyExists)
	p2, err := c.ChangePolicy(ctx, policyInput(t, g, idgen.New(), false))
	require.NoError(t, err)
	require.False(t, p2.Enabled)
	for _, descending := range []bool{false, true} {
		q := listing.Query{Page: listing.Page{Limit: 2}, OrderBy: []listing.OrderField{{
			Field: "create_time",
			Desc:  descending,
		}}}
		rows, total, err := c.ListPolicies(ctx, g.TenantID, q)
		require.NoError(t, err)
		require.EqualValues(t, 2, total)
		require.Len(t, rows, 2)
		require.Equal(t, descending, rows[0].ID == p2.ID)
		q.Filter = []listing.FilterCondition{{Field: "enabled", Op: listing.OpEq, Value: "true"}}
		rows, total, err = c.ListPolicies(ctx, g.TenantID, q)
		require.NoError(t, err)
		require.EqualValues(t, 1, total)
		require.Equal(t, []rollup.Policy{p}, rows)
	}
	_, err = c.GetPolicy(ctx, idgen.New(), p.ID)
	require.ErrorIs(t, err, biz.ErrRollupPolicyNotFound)
	current, err := c.GetPolicy(ctx, g.TenantID, p.ID)
	require.NoError(t, err)
	require.Equal(t, p, current)
	disable := rollup.Change{ID: p.ID, SetEnabled: true, Enabled: false, ExpectedRevision: p.Revision + 1}
	req, err := grant.NewRequest(g, "update_policy", uuid.New(), disable)
	require.NoError(t, err)
	_, err = c.ChangePolicy(ctx, rollup.Input{Change: disable, Request: req, Grant: g})
	require.True(t, errorx.IsCode(err, errorx.CodeAborted))
	disable.ExpectedRevision = p.Revision
	req, err = grant.NewRequest(g, "update_policy", uuid.New(), disable)
	require.NoError(t, err)
	updated, err := c.ChangePolicy(ctx, rollup.Input{Change: disable, Request: req, Grant: g})
	require.NoError(t, err)
	require.Equal(t, rollup.Disabled, updated.State)
	require.EqualValues(t, 2, updated.Revision)
	require.WithinDuration(t, p.CreatedAt, updated.UpdatedAt, time.Minute)
	orig, err := c.ChangePolicy(ctx, in)
	require.NoError(t, err)
	require.Equal(t, p, orig)
	_, err = c.ChangePolicy(ctx, policyInput(t, g, idgen.New(), true))
	require.NoError(t, err)
	require.Error(t, d.Writer.Conn(ctx).Exec("SELECT permission FROM rollup_policy").Error)
	require.Error(t, d.Platform.Conn(ctx).Exec("SELECT minute FROM rollup_schedule").Error)
	require.NoError(t, d.Platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		var ids []struct{ ID uuid.UUID }
		result := d.Platform.Conn(ctx).Raw("SELECT id,tenant_id,next_attempt_at FROM rollup_schedule").Scan(&ids)
		require.Len(t, ids, 1)
		return result.Error
	}))
}
