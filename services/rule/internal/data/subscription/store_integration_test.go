//go:build integration

package subscription

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

type approved struct{}

func (approved) Valid() bool       { return true }
func (approved) CanDispatch() bool { return true }

type permissions struct{ denied, deniedPermission string }

func (p *permissions) Check(_ context.Context, a biz.Actor, permissions []string) (biz.Permit, error) {
	if p.denied == a.ID || slices.Contains(permissions, p.deniedPermission) {
		return biz.Permit{}, biz.ErrDenied
	}
	a.Epochs = biz.Epochs{Tenant: 1, Principal: 2, Grant: 3}
	return biz.Permit{Actor: a, Check: approved{}}, nil
}

type registry struct {
	tenant     string
	references int64
}

func (r *registry) Ensure(ctx context.Context, id string) error {
	if _, ok := db.TxFromContext(ctx); !ok || id != r.tenant {
		return biz.ErrInvalid
	}
	return nil
}

func (r *registry) References(context.Context, string, string, string, int64) (int64, error) {
	return r.references, nil
}

func (r *registry) Tenants(_ context.Context, after string, _ int) ([]string, error) {
	if after == "" {
		return []string{r.tenant}, nil
	}
	return nil, nil
}

type harness struct {
	pools     *testkit.DB
	kv        *testutil.Valkey
	clk       *clock.Fake
	store     *Store
	service   *biz.Service
	auth      *permissions
	registry  *registry
	locator   Locator
	k         biz.Key
	app, user biz.Actor
	sub       biz.Subscription
}

func TestSubscriptions(t *testing.T) {
	pools := testkit.Open(t)
	kv, err := testutil.StartValkey(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, kv.Terminate()) })
	run := func(name string, fn func(*testing.T, *harness)) {
		t.Run(name, func(t *testing.T) { fn(t, newHarness(t, pools, kv)) })
	}
	run("management", management)
	run("tickets", tickets)
	run("ticketRace", ticketRace)
	run("slots", slots)
	run("delivery", delivery)
	run("recovery", recovery)
	run("independentPermissions", independentPermissions)
	run("historyGaps", historyGaps)
	run("sendGuards", sendGuards)
	run("pendingStats", pendingStats)
	run("failures", failures)
	run("removal", removal)
}

func newHarness(t *testing.T, pools *testkit.DB, kv *testutil.Valkey) *harness {
	t.Helper()
	clk := clock.NewFake(clock.Real().Now().UTC().Truncate(time.Millisecond))
	tenant := idgen.NewString()
	recorder, err := audit.NewRecorder("rule", outbox.NewWriter(outbox.WriterOptions{
		Service: "rule", Clock: clk, IDs: idgen.V7{},
	}), audit.WithClock(clk))
	require.NoError(t, err)
	auth := &permissions{}
	registry := &registry{tenant: tenant}
	allow := func(id string) bool { return id == tenant }
	store := &Store{
		Gate: biz.Gate{Internal: allow, External: allow},
		DB:   pools.App, Clock: clk, Audit: recorder, Catalog: registry, Discovery: registry,
		Authority: auth, Epoch: "sub-it",
		TenantLimit: func(context.Context, string, string) (int64, error) { return 100, nil },
		Quotas:      map[string]Quota{tenant: {Entries: 5000, BytesPerSecond: 4096}},
	}
	locator := Locator{Client: &cache.Client{UniversalClient: kv.NewClient(t)}, Clock: clk}
	h := &harness{
		pools: pools, kv: kv, clk: clk, store: store, auth: auth, registry: registry, locator: locator,
		k: biz.Key{Tenant: tenant}, user: biz.Actor{Tenant: tenant, ID: idgen.NewString()},
		app: biz.Actor{Tenant: tenant, ID: idgen.NewString(), App: true, KeyRef: idgen.NewString(), AppRevision: 1},
	}
	h.service = biz.New(store, auth, locator, nil, clk, nil, store.Gate)
	h.create(t)
	return h
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("操作失败 %v，原因 %v", err, errors.Unwrap(err))
	}
}

func (h *harness) cmd(op string, a biz.Actor, revision int64) biz.Command {
	req := uuid.NewV4().String()
	return biz.Command{
		Query: biz.Query{Key: h.k, Method: op}, Actor: a, Revision: revision,
		RequestID: req, Fingerprint: sha256.Sum256([]byte(req)),
	}
}

func (h *harness) create(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	sub := biz.Subscription{
		DisplayName: "温控", Sources: []biz.Source{{Kind: "PROPERTY", Product: idgen.NewString()}},
		Fields: []biz.Field{
			{SourcePath: "dp.temp", OutputName: "temperature", Type: "DOUBLE", Unit: "℃"},
			{SourcePath: "dp.humidity", OutputName: "humidity", Type: "DOUBLE", Unit: "%", SkipMissing: true},
		},
		Retention: biz.Retention{Duration: 2 * time.Hour, Count: 100}, Schema: 1,
	}
	c := h.cmd("create_subscription", h.user, 0)
	r, err := h.service.Manage(ctx, c, biz.Edit{Sub: sub})
	must(t, err)
	require.False(t, r.Sub.Enabled)
	require.NotEmpty(t, r.Sub.ID)
	duplicate, err := h.service.Manage(ctx, c, biz.Edit{Sub: sub})
	must(t, err)
	require.Equal(t, r, duplicate)
	c.Fingerprint[0] ^= 1
	_, err = h.service.Manage(ctx, c, biz.Edit{Sub: sub})
	require.ErrorIs(t, err, biz.ErrInvalid)
	h.k.Subscription = r.Sub.ID
	enabled, err := h.service.Manage(ctx, h.cmd("enable", h.user, 1), biz.Edit{})
	must(t, err)
	h.sub = enabled.Sub
	require.True(t, h.sub.Enabled)
	require.True(t, h.sub.Owner.Epochs.Valid())
	group := biz.Group{DisplayName: "接入", Start: "EARLIEST", Window: 4, Apps: []string{h.app.ID}}
	result, err := h.service.Manage(ctx, h.cmd("create_group", h.user, 0), biz.Edit{Group: group})
	must(t, err)
	h.k.Group = result.View.Group.ID
	require.NotEmpty(t, h.k.Group)
}

func management(t *testing.T, h *harness) {
	ctx := t.Context()
	st, err := h.service.Read(ctx, h.user, biz.Query{Key: h.k, Method: "get"})
	must(t, err)
	require.Equal(t, h.sub, st.Sub)
	require.Equal(t, []string{h.app.ID}, st.Group.Apps)
	target, err := h.store.Lookup(ctx, h.k.Tenant, h.k.Subscription, 2)
	must(t, err)
	require.True(t, target.CanComplete)
	require.Equal(t, "℃", target.Inputs["temperature"].Unit)
	require.Equal(t, "dp.temp", target.Projection["temperature"])
	require.Equal(t, map[string]bool{"humidity": true}, target.OptionalInputs)
	_, err = h.store.Lookup(ctx, h.k.Tenant, h.k.Subscription, 1)
	require.ErrorIs(t, err, biz.ErrConflict)
	_, err = h.store.Get(db.WithTenant(ctx, idgen.NewString()), biz.Query{Key: h.k})
	require.ErrorIs(t, err, biz.ErrDenied)
	other := h.k
	other.Tenant = idgen.NewString()
	_, err = h.store.Get(ctx, biz.Query{Key: other})
	require.ErrorIs(t, err, biz.ErrNotFound)
	managerLists(t, h)
	managerChanges(t, h)
}

func managerLists(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	for _, kind := range []string{"groups", "subscriptions"} {
		q := biz.ListQuery{Kind: kind, Key: h.k, Limit: 20}
		q.Key.Group = ""
		if kind == "subscriptions" {
			q.Key.Subscription = ""
			q.State = "ENABLED"
		}
		who := h.user
		who.Restricted = true
		page, err := h.service.List(ctx, who, q)
		must(t, err)
		require.Equal(t, int32(1), page.Total)
		who.ID = idgen.NewString()
		page, err = h.service.List(ctx, who, q)
		if kind == "groups" {
			require.ErrorIs(t, err, biz.ErrNotFound)
		} else {
			must(t, err)
		}
		require.Zero(t, page.Total)
	}
	view, stats, _, err := h.service.Stats(ctx, h.cmd("stats", h.app, 0))
	must(t, err)
	require.Empty(t, view.Group.Apps)
	require.Zero(t, stats.Outstanding)
}

func managerChanges(t *testing.T, h *harness) {
	ctx := t.Context()
	apps := []string{h.app.ID, idgen.NewString()}
	r, err := h.service.Manage(ctx, h.cmd("update_group", h.user, 1),
		biz.Edit{Mask: []string{"apps", "max_inflight"}, Group: biz.Group{Apps: apps, Window: 10}})
	must(t, err)
	require.Equal(t, int64(2), r.View.Group.ACL)
	require.Equal(t, int64(1), r.View.Group.Generation)
	_, err = h.service.Manage(ctx, h.cmd("delete_group", h.user, 2), biz.Edit{})
	require.ErrorIs(t, err, biz.ErrReferenced)
	_, err = h.service.Manage(ctx, h.cmd("pause", h.user, 2), biz.Edit{})
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("resume", h.user, 3), biz.Edit{})
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("pause", h.user, 4), biz.Edit{})
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("delete_group", h.user, 5), biz.Edit{})
	must(t, err)
	h.k.Group = ""
	_, err = h.service.Manage(ctx, h.cmd("disable", h.user, 2), biz.Edit{})
	must(t, err)
	h.registry.references = 1
	_, err = h.service.Manage(ctx, h.cmd("delete_subscription", h.user, 3), biz.Edit{})
	require.ErrorIs(t, err, biz.ErrReferenced)
	h.registry.references = 0
	_, err = h.service.Manage(ctx, h.cmd("delete_subscription", h.user, 3), biz.Edit{})
	must(t, err)
	_, err = h.store.Get(ctx, biz.Query{Key: h.k})
	require.ErrorIs(t, err, biz.ErrNotFound)
}

func tickets(t *testing.T, h *harness) {
	ctx := t.Context()
	c := h.cmd("issue_ticket", h.app, 1)
	const ip = "192.0.2.1"
	issued, err := h.service.Issue(ctx, c, ip)
	must(t, err)
	require.Len(t, issued.Ticket, 43)
	_, err = h.service.Issue(ctx, c, ip)
	require.ErrorIs(t, err, biz.ErrConflict)
	path := h.k
	path.Tenant = ""
	_, _, err = h.service.Open(ctx, path, "192.0.2.2", issued.Ticket)
	require.ErrorIs(t, err, biz.ErrTicket)
	session, permit, err := h.service.Open(ctx, path, ip, issued.Ticket)
	must(t, err)
	require.True(t, h.service.Writable(permit))
	require.Equal(t, h.app.ID, session.Ticket.Actor.ID)
	_, _, err = h.service.Open(ctx, path, ip, issued.Ticket)
	require.ErrorIs(t, err, biz.ErrTicket)
	_, err = h.service.Renew(ctx, session)
	must(t, err)
	h.auth.denied = h.app.ID
	_, err = h.service.Renew(ctx, session)
	require.ErrorIs(t, err, biz.ErrDenied)
	h.auth.denied = ""
	h.clk.Advance(biz.SessionTTL)
	_, err = h.service.Renew(ctx, session)
	require.ErrorIs(t, err, biz.ErrTicket)
	h.service.Close(ctx, session)
}
