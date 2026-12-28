package biz

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func request(a Actor) Call { return Call{Actor: a, Method: "mutate", RequestID: uuid.New()} }
func op(a Actor, r *Resource, verb string) *Edit {
	return &Edit{
		Call: request(a), Kind: r.Kind, Reference: r.Reference, Expected: r.Sequence,
		Verb: verb, Digest: r.Digest,
	}
}

func (f *fixture) create(t *testing.T, k Kind, d Definition) *Resource {
	t.Helper()
	r, err := f.s.Edit(t.Context(), &Edit{Call: request(f.editor), Kind: k, Verb: "create", Content: d})
	require.NoError(t, err)
	require.Equal(t, Draft, r.State)
	require.Len(t, r.Digest, 32)
	return r
}

func (f *fixture) submit(t *testing.T, r *Resource) *Resource {
	t.Helper()
	x, err := f.s.Edit(t.Context(), op(f.editor, r, "submit"))
	require.NoError(t, err)
	require.Equal(t, Review, x.State)
	return x
}

func (f *fixture) publish(t *testing.T, r *Resource) *Resource {
	t.Helper()
	if r.State == Draft {
		r = f.submit(t, r)
	}
	who := f.editor
	if r.dualApproval() {
		_, err := f.s.Edit(t.Context(), op(f.editor, r, "publish"))
		require.ErrorIs(t, err, ErrApproval)
		who = f.reviewer
	}
	if r.Kind == Channel && r.Approval.External {
		probe, err := f.s.TestChannel(t.Context(), op(f.editor, r, "test"))
		require.NoError(t, err)
		require.Equal(t, "CONNECTED", probe.Result)
	}
	x, err := f.s.Edit(t.Context(), op(who, r, "publish"))
	require.NoError(t, err)
	require.Equal(t, Published, x.State)
	return x
}

func mailDefinition() Definition {
	return Definition{
		DisplayName: "邮箱", Verification: true, ChannelType: dispatch.SMTP,
		Endpoint: dispatch.Endpoint{
			Host: "mail.example.test", Username: "gateway", Sender: "notify@example.test",
			Password: rand.Text(),
		},
	}
}

func inboxDefinition() Definition { return Definition{DisplayName: "站内信", ChannelType: Inbox} }

func (f *fixture) buildRoute(t *testing.T, ch *Resource, merge time.Duration, sel ...Selector) *Resource {
	t.Helper()
	typ := ch.Definition.ChannelType
	def := Definition{
		DisplayName: "汇总", Category: CategoryAlarm, DefaultLocale: "zh-CN",
		Variables: []Variable{{Key: "count", Type: "INTEGER", Required: true, Minimum: 1, Maximum: 100}},
		Localizations: []Localization{{Locale: "zh-CN", Variants: map[dispatch.Channel]Variant{
			typ: {Title: "提醒", Body: "共 {{count}} 项", Summary: "共 {{member_count}} 条"},
		}}},
	}
	tpl := f.publish(t, f.create(t, Template, def))
	route := Definition{
		DisplayName: "路由", Category: CategoryAlarm, DefaultLocale: "zh-CN", Sources: []string{SourceAlarm},
		MergeWindow: merge, Bindings: []Binding{{
			Channel: ch.Reference, Template: tpl.Reference,
			Selectors: sel,
		}},
	}
	return f.publish(t, f.create(t, Route, route))
}

func (f *fixture) inboxRoute(t *testing.T, merge time.Duration, sel ...Selector) *Resource {
	t.Helper()
	if len(sel) == 0 {
		sel = []Selector{{Kind: User, ID: f.editor.UserID}}
	}
	return f.buildRoute(t, f.publish(t, f.create(t, Channel, inboxDefinition())), merge, sel...)
}

func TestDirectSubjects(t *testing.T) {
	who, tenant := idgen.New(), idgen.New()
	_, err := Direct(t.Context(), false)
	require.ErrorIs(t, err, ErrDenied)
	for _, p := range []*principal.Principal{
		{Type: principal.TypeService},
		{Type: principal.TypeApp},
		{Type: principal.TypeUser},
		{Type: principal.TypeUser, ID: "bad", TenantID: tenant.String()},
		{
			Type: principal.TypeUser, ID: who.String(), TenantID: tenant.String(),
			HomeTenantID: idgen.NewString(),
		},
		{Type: principal.TypeUser, ID: who.String(), TenantID: tenant.String(), PlatformAdmin: true},
	} {
		_, err := Direct(principal.WithPrincipal(t.Context(), p), false)
		require.ErrorIs(t, err, ErrDenied)
	}
	p := &principal.Principal{Type: principal.TypeUser, ID: who.String(), TenantID: tenant.
		String(), DataScope: principal.ScopeSelf}
	ctx := principal.WithPrincipal(t.Context(), p)
	_, err = Direct(ctx, true)
	require.ErrorIs(t, err, ErrDenied)
	actor, err := Direct(ctx, false)
	require.NoError(t, err)
	require.Equal(t, Actor{TenantID: tenant, UserID: who}, actor)
	p.DataScope = principal.ScopeAll
	admin, err := Direct(principal.WithPrincipal(t.Context(), p), true)
	require.NoError(t, err)
	require.True(t, admin.All)
}

func TestJournalAndApproval(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	s := f.s
	_, err := s.NewCall(f.editor, "", "create", idgen.NewString(), nil)
	require.Error(t, err)
	call, err := s.NewCall(f.editor, "", "create", uuid.NewString(), []byte("args"))
	require.NoError(t, err)
	require.Len(t, call.Digest, 32)
	in := &Edit{Call: call, Kind: Channel, Verb: "create", Content: inboxDefinition()}
	first, err := s.Edit(ctx, in)
	require.NoError(t, err)
	replay, err := s.Edit(ctx, in)
	require.NoError(t, err)
	require.Equal(t, first.ID, replay.ID)
	require.Equal(t, 1, f.records)
	_, err = s.Get(ctx, f.editor, Channel, first.Reference)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = s.Get(ctx, Actor{}, Channel, Reference{})
	require.ErrorIs(t, err, ErrDenied)
	_, _, err = s.List(ctx, Actor{}, Channel, Page{})
	require.ErrorIs(t, err, ErrDenied)
	rows, n, err := s.List(ctx, f.editor, Channel, Page{})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int32(1), n)
	review := f.submit(t, first)
	stale := op(f.editor, first, "submit")
	_, err = s.Edit(ctx, stale)
	require.ErrorIs(t, err, ErrConflict)
	wrong := op(f.reviewer, review, "reject")
	wrong.Digest = nil
	_, err = s.Edit(ctx, wrong)
	require.ErrorIs(t, err, ErrApproval)
	next, err := s.Edit(ctx, op(f.reviewer, review, "reject"))
	require.NoError(t, err)
	require.Empty(t, next.Grants)
	published := f.publish(t, next)
	edit := op(f.editor, published, "update")
	edit.Mask = []string{"display_name"}
	edit.Content.DisplayName = "修订版"
	draft, err := s.Edit(ctx, edit)
	require.NoError(t, err)
	require.Equal(t, Draft, draft.State)
	require.Greater(t, draft.Version, published.Version)
	require.NotEqual(t, draft.RevisionID, published.RevisionID)
	old, err := s.Get(ctx, f.editor, Channel, published.Reference)
	require.NoError(t, err)
	require.Equal(t, Published, old.State)
	_, err = s.Edit(ctx, op(f.editor, published, "delete"))
	require.ErrorIs(t, err, ErrDisabled)
	off, err := s.Edit(ctx, op(f.editor, published, "disable"))
	require.NoError(t, err)
	require.Equal(t, Disabled, off.State)
	deleted, err := s.Edit(ctx, op(f.editor, draft, "delete"))
	require.NoError(t, err)
	require.Equal(t, Retired, deleted.State)
	_, err = s.Edit(ctx, op(f.editor, deleted, "submit"))
	require.ErrorIs(t, err, ErrNotFound)
}

func TestRolloutAndRevocationAtCommit(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	draft := f.create(t, Channel, inboxDefinition())
	f.stale = true
	_, err := f.s.Edit(ctx, op(f.editor, draft, "submit"))
	require.ErrorIs(t, err, ErrUnavailable)
	f.stale = false
	review := f.submit(t, draft)
	active := f.s.gate
	f.s.gate = rollout.Gate{}
	_, err = f.s.Edit(ctx, op(f.editor, review, "publish"))
	require.ErrorIs(t, err, ErrDenied)
	f.s.gate = active
	channel := f.publish(t, review)
	_, err = f.s.Edit(ctx, op(Actor{}, channel, "disable"))
	require.ErrorIs(t, err, ErrDenied)
	other := f.editor
	other.TenantID = idgen.New()
	_, err = f.s.TestChannel(ctx, op(other, channel, "test"))
	require.ErrorIs(t, err, ErrNotFound)
	f.s.gate = rollout.Gate{}
	_, err = f.s.TestChannel(ctx, op(f.editor, channel, "test"))
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.s.SendTest(ctx, op(f.editor, channel, "test"), Selector{Kind: User, ID: f.editor.UserID}, true)
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.s.Edit(ctx, op(f.editor, channel, "disable"))
	require.NoError(t, err)
	_, err = f.s.Get(ctx, f.editor, Channel, channel.Reference)
	require.NoError(t, err)
	_, err = f.s.RequestSelf(ctx, new(request(f.editor)), "EMAIL")
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.s.RequestContact(ctx, op(f.reviewer, review, "request"))
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.s.Verify(ctx, &Verify{Call: request(f.editor)})
	require.ErrorIs(t, err, ErrDenied)
	f.s.gate, err = (rollout.Config{Internal: f.editor.TenantID.String()}).Compile("test")
	require.NoError(t, err)
	external := f.create(t, Channel, mailDefinition())
	_, err = f.s.Edit(ctx, op(f.editor, external, "submit"))
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.s.TestChannel(ctx, op(f.editor, external, "test"))
	require.ErrorIs(t, err, ErrDenied)
}

func TestConditionalWriteFailures(t *testing.T) {
	f := newFixture(t)
	call, err := f.s.NewCall(f.editor, "", "update", "", nil)
	require.NoError(t, err)
	require.Empty(t, call.Digest)
	f.errorAtRead = ErrUnavailable
	_, err = f.s.Edit(t.Context(), &Edit{Call: request(f.editor)})
	require.ErrorIs(t, err, ErrUnavailable)
	f.errorAtRead = nil
	f.errorAtSave = ErrConflict
	_, err = f.s.Edit(t.Context(), &Edit{Call: call, Verb: "create", Kind: Channel, Content: inboxDefinition()})
	require.ErrorIs(t, err, ErrConflict)
	f.errorAtSave = nil
	cmd := request(f.editor)
	saved := &Change{Name: "first"}
	value, err := f.s.mutate(t.Context(), &cmd, func(context.Context) (commit, error) {
		f.req[cmd.RequestID] = saved
		return nil, nil
	})
	require.NoError(t, err)
	require.Same(t, saved, value)
}

func TestNotificationPolicies(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ref := Reference{ID: idgen.New(), Version: 1}
	for _, d := range []Definition{
		{DisplayName: "", ChannelType: Inbox},
		{DisplayName: "X\x00", ChannelType: Inbox},
		{DisplayName: "X", ChannelType: Inbox, RateLimit: 101},
		{DisplayName: "X", ChannelType: Inbox, Verification: true},
		{DisplayName: "X", ChannelType: dispatch.AliVoice, Verification: true},
		{DisplayName: "X", ChannelType: dispatch.SMTP},
	} {
		r := Resource{Kind: Channel, Definition: d}
		require.Error(t, r.validate(now))
	}
	d := mailDefinition()
	d.RequireReceipt = true
	require.ErrorIs(t, (&Resource{Kind: Channel, Definition: d}).validate(now), ErrReceipt)
	d = Definition{ChannelType: dispatch.AliSMS, Verification: true}
	require.Error(t, d.providerTemplates())
	d.VerificationTemplate = "safe_01"
	d.TestTemplate = "bad template"
	require.Error(t, d.providerTemplates())
	d = Definition{Category: CategoryAlarm, Sources: []string{SourceAlarm}, DefaultLocale: "en"}
	require.ErrorIs(t, d.route(), ErrSelector)
	d.Bindings = []Binding{{Channel: ref, Template: ref}}
	require.ErrorIs(t, d.route(), ErrSelector)
	for range 5 {
		d.Bindings[0].Selectors = append(d.Bindings[0].Selectors, Selector{Kind: OnCall, ID: idgen.New()})
	}
	require.ErrorIs(t, d.route(), ErrSelector)
	d.Bindings[0].Selectors = d.Bindings[0].Selectors[:1]
	d.MergeWindow = time.Second
	require.Error(t, d.route())
	d.MergeWindow = 0
	d.MaxAge = 25 * time.Hour
	require.Error(t, d.route())
	d.MaxAge = time.Hour
	d.Category = CategoryRule
	require.Error(t, d.route())
	d.Sources = []string{SourceRule}
	require.NoError(t, d.route())
	require.False(t, allowedSelector(Selector{Kind: User, ID: idgen.New(), Descendants: true}, Inbox, true))
	require.False(t, allowedSelector(Selector{Kind: User}, Inbox, true))
	require.False(t, allowedSelector(Selector{Kind: "private", ID: idgen.New()}, Inbox, true))
	require.False(t, allowedSelector(Selector{Kind: Endpoint}, dispatch.Webhook, false))
	require.True(t, allowedSelector(Selector{Kind: Endpoint}, dispatch.Webhook, true))
	require.False(t, allowedSelector(Selector{Kind: External, Version: 1, ID: idgen.New()}, Inbox, true))
	require.Equal(t, "***5678", maskAddress("+8613812345678"))
	require.Equal(t, "***", maskAddress("x"))
	require.Equal(t, "***@example.test", maskAddress("a@example.test"))
}
