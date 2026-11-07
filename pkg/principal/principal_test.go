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
