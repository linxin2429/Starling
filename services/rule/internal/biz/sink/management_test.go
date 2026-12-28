package sink

import (
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestManagementScope(t *testing.T) {
	_, err := User(t.Context(), false)
	require.ErrorIs(t, err, ErrDenied)
	for _, tc := range []struct {
		kind        principal.Type
		scope       principal.DataScope
		home        string
		read, write bool
	}{
		{principal.TypeUser, principal.ScopeAll, "", true, true},
		{principal.TypeUser, principal.ScopeSelf, "", true, false},
		{principal.TypeUser, principal.ScopeAll, "platform", false, false},
		{principal.TypeApp, principal.ScopeAll, "", false, false},
		{principal.TypeService, principal.ScopeAll, "", false, false},
	} {
		p := principal.Principal{
			Type: tc.kind, DataScope: tc.scope, HomeTenantID: tc.home,
			TenantID: "company", ID: "user",
		}
		ctx := principal.WithPrincipal(t.Context(), &p)
		_, err := User(ctx, false)
		require.Equal(t, tc.read, err == nil)
		_, err = User(ctx, true)
		require.Equal(t, tc.write, err == nil)
	}
	c := errorx.NewCatalog()
	Messages(c)
	require.NotEqual(t, ErrTest.Message(), c.Localize(ErrTest, errorx.LangEnUS))
}

func TestLifecycle(t *testing.T) {
	now := time.Unix(1780000000, 0)
	d := sample(Webhook)
	f := Facts{Route: routeFor(d)}
	c := Change{Operation: Create, DisplayName: new("client"), Config: &d, RequestID: uuid.NewV4().String()}
	require.NoError(t, c.Prepare(f.Route))
	current, err := c.Apply(Target{}, f, now)
	require.NoError(t, err)
	require.Equal(t, Draft, current.State)
	require.Same(t, &d, current.Visible())
	require.Nil(t, current.Config(0))
	secret := credential()
	change := func(op string, want error) {
		t.Helper()
		cmd := Change{
			Operation: op, TargetID: current.ID, Expected: current.Revision, Revision: 1,
			Credential: &secret, CredentialVersion: 1,
		}
		if op == Publish {
			diff, err := current.Preview(1, f)
			require.NoError(t, err)
			cmd.DiffDigest = diff.Digest[:]
		}
		require.NoError(t, cmd.Prepare(f.Route))
		next, err := cmd.Apply(current, f, now)
		require.ErrorIs(t, err, want)
		if want == nil {
			current = next
		}
	}
	change(Enable, ErrState)
	change(Stage, nil)
	require.Equal(t, int64(1), current.LatestCredential)
	change(Test, ErrState)
	f.CredentialState = "STAGED"
	f.Tests = 1
	change(Test, ErrQuota)
	f.Tests = 0
	change(Test, nil)
	change(Publish, ErrTest)
	f.PassedAt = now.Add(-11 * time.Minute)
	change(Publish, ErrTest)
	f.PassedAt = now.Add(-10 * time.Minute)
	change(Publish, nil)
	require.Equal(t, Disabled, current.State)
	require.Equal(t, int64(1), current.ActiveRevision)
	require.Same(t, &d, current.Visible())
	change(Enable, ErrState)
	change(Activate, nil)
	change(Enable, nil)
	change(Delete, ErrState)
	change(Reset, ErrState)
	current.Circuit = Open
	change(Reset, nil)
	change(Disable, nil)
	require.Equal(t, int64(3), current.SendEpoch)
	change(Enable, nil)
	f.CredentialState = Active
	change(Revoke, nil)
	require.Equal(t, Disabled, current.State)
	change(Enable, ErrState)
	f.Pending = 1
	change(Delete, ErrState)
	f.Pending = 0
	change(Delete, nil)
	require.Equal(t, Deleted, current.State)
}

func TestChangePreconditions(t *testing.T) {
	d := sample(Webhook)
	r := routeFor(d)
	for _, c := range []Change{
		{Operation: Reconcile, Expected: 1},
		{Operation: Edit, Expected: 0},
		{Operation: Create, DisplayName: new(" ")},
		{Operation: Create},
		{Operation: Create, Config: &Destination{}},
		{Operation: Stage, RequestID: uuid.NewV7().String(), Expected: 1},
	} {
		require.Error(t, c.Prepare(r))
	}
	before := Target{ID: "id", Revision: 4, State: Active, Published: &d, ActiveRevision: 2}
	edit := Change{Operation: Edit, DisplayName: new("new"), Config: new(d), Expected: 3}
	f := Facts{Route: r}
	now := time.Unix(1, 0)
	_, err := edit.Apply(before, f, now)
	require.ErrorIs(t, err, ErrConflict)
	edit.Expected = 4
	edit.Config.Path = "/other"
	edit.Config.Host = "next.example.org"
	edit.Config.Projection = []Projection{{SourcePath: "temp", OutputName: "t", ScalarType: "DOUBLE"}}
	next, err := edit.Apply(before, f, now)
	require.NoError(t, err)
	require.Equal(t, "new", next.DisplayName)
	require.Equal(t, int64(5), next.DraftRevision)
	require.Equal(t, d.Path, next.Config(2).Path)
	_, err = next.Preview(4, f)
	require.ErrorIs(t, err, ErrConflict)
	delta, err := next.Preview(5, f)
	require.NoError(t, err)
	require.Equal(t, []string{"endpoint", "resource", "projection"}, delta.Fields)
	publish := Change{Operation: Publish, Expected: 5, Revision: 5, DiffDigest: delta.Digest[:]}
	_, err = publish.Apply(next, f, now)
	require.ErrorIs(t, err, ErrState)
	f.Pending = 1
	_, err = publish.Apply(next, f, now)
	require.ErrorIs(t, err, ErrConflict)
}
