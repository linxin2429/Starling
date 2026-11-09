package principal_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/dengxinlin/iot-platform/pkg/principal"
)

func TestPrincipalContext(t *testing.T) {
	t.Parallel()
	_, ok := principal.From(context.Background())
	assert.False(t, ok)
	_, ok = principal.From(principal.WithPrincipal(context.Background(), nil))
	assert.False(t, ok, "nil 主体视为不存在")

	p := &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: "t1", Roles: []string{"admin"}}
	ctx := principal.WithPrincipal(context.Background(), p)
	got, ok := principal.From(ctx)
	assert.True(t, ok)
	assert.Same(t, p, got)
	assert.True(t, got.HasRole("admin"))
	assert.False(t, got.HasRole("viewer"))
	assert.False(t, got.IsService())

	var nilP *principal.Principal
	assert.False(t, nilP.HasRole("admin"))
	assert.False(t, nilP.IsService())

	_, ok = principal.Token(ctx)
	assert.False(t, ok)
	tok, ok := principal.Token(principal.WithToken(ctx, "jwt"))
	assert.True(t, ok)
	assert.Equal(t, "jwt", tok)
}

func TestTypeString(t *testing.T) {
	t.Parallel()
	cases := map[principal.Type]string{
		principal.TypeUser: "user", principal.TypeApp: "app", principal.TypeService: "service",
		principal.TypeDevice: "device", principal.TypeUnspecified: "unspecified",
	}
	for typ, want := range cases {
		assert.Equal(t, want, typ.String())
	}
	assert.True(t, (&principal.Principal{Type: principal.TypeService}).IsService())
}

func TestActorTenantID(t *testing.T) {
	t.Parallel()
	var nilP *principal.Principal
	assert.Empty(t, nilP.ActorTenantID())
	assert.Equal(t, "t1", (&principal.Principal{TenantID: "t1"}).ActorTenantID())
	assert.Equal(t, "platform", (&principal.Principal{TenantID: "t1", HomeTenantID: "platform"}).ActorTenantID(),
		"代租户操作时操作者租户取 htid")
}

func TestWithTokenEmptyClearsUpstream(t *testing.T) {
	t.Parallel()
	ctx := principal.WithToken(context.Background(), "upstream")
	_, ok := principal.Token(principal.WithToken(ctx, ""))
	assert.False(t, ok, "空令牌覆盖上游令牌，出站时改用服务身份")
}

func TestParseType(t *testing.T) {
	t.Parallel()
	for _, typ := range []principal.Type{
		principal.TypeUser, principal.TypeApp, principal.TypeService, principal.TypeDevice,
	} {
		got, ok := principal.ParseType(typ.String())
		assert.True(t, ok)
		assert.Equal(t, typ, got)
	}
	for _, bad := range []string{"", "unspecified", "USER", "admin"} {
		_, ok := principal.ParseType(bad)
		assert.False(t, ok, bad)
	}
}
