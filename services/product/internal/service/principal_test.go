package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestCallerFrom(t *testing.T) {
	t.Parallel()
	tenant := uuid.Must(uuid.NewV7())
	p := &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: tenant.String()}
	c, err := CallerFrom(principal.WithPrincipal(context.Background(), p))
	require.NoError(t, err)
	assert.Equal(t, tenant, c.TenantID)
	assert.Same(t, p, c.Principal)
}

func TestCallerFromErrors(t *testing.T) {
	t.Parallel()
	svcCtx := func(tid string) context.Context {
		return principal.WithPrincipal(context.Background(),
			&principal.Principal{Type: principal.TypeService, ID: "device", TenantID: tid})
	}
	tests := []struct {
		name string
		ctx  context.Context
		want errorx.Code
	}{
		{"no_principal", context.Background(), errorx.CodeUnauthenticated},
		// 服务主体没有租户
		{"service_without_tenant", svcCtx(""), errorx.CodePermissionDenied},
		{"invalid_tenant", svcCtx("x"), errorx.CodePermissionDenied},
		{"nil_tenant", svcCtx(uuid.Nil.String()), errorx.CodePermissionDenied},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := CallerFrom(tt.ctx)
			assert.Equal(t, tt.want, errorx.CodeOf(err))
		})
	}
}
