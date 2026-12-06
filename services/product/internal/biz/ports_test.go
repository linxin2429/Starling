package biz

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestCreatedBy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		p    *principal.Principal
		want string
	}{
		{"no_principal", nil, "system:product"},
		{"user", &principal.Principal{Type: principal.TypeUser, ID: "u1"}, "user:u1"},
		{"app", &principal.Principal{Type: principal.TypeApp, ID: "a1"}, "app:a1"},
		{"service", &principal.Principal{Type: principal.TypeService, ID: "device"}, "system:device"},
		{"unknown_type", &principal.Principal{Type: principal.TypeDevice, ID: "d1"}, "system:product"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			if tt.p != nil {
				ctx = principal.WithPrincipal(ctx, tt.p)
			}
			assert.Equal(t, tt.want, CreatedBy(ctx))
		})
	}
}

func TestActorTenant(t *testing.T) {
	t.Parallel()
	tenant := uuid.Must(uuid.NewV7())
	tests := []struct {
		name     string
		p        *principal.Principal
		want     uuid.UUID
		platform bool
	}{
		{"no_principal", nil, uuid.Nil, false},
		{"tenant", &principal.Principal{Type: principal.TypeUser, ID: "u", TenantID: tenant.String()}, tenant, false},
		{
			"platform_tenant", &principal.Principal{Type: principal.TypeUser, ID: "u", TenantID: PlatformTenantID.String()},
			PlatformTenantID, true,
		},
		{"platform_staff_acting", &principal.Principal{
			Type: principal.TypeUser, ID: "u", TenantID: tenant.String(), HomeTenantID: PlatformTenantID.String(),
		}, PlatformTenantID, true},
		{"invalid_tenant", &principal.Principal{Type: principal.TypeUser, ID: "u", TenantID: "bad"}, uuid.Nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			if tt.p != nil {
				ctx = principal.WithPrincipal(ctx, tt.p)
			}
			assert.Equal(t, tt.want, ActorTenantID(ctx))
			assert.Equal(t, tt.platform, IsPlatformActor(ctx))
		})
	}
}

func TestSystemActorAndErrors(t *testing.T) {
	t.Parallel()
	a := SystemActor("product")
	assert.Equal(t, principal.TypeService, a.Type)
	assert.Equal(t, "product", a.ID)

	e := errorx.From(QuotaExceeded(QuotaTSLBytesPerTenant))
	assert.Equal(t, errorx.CodeResourceExhausted, e.Code())
	assert.Equal(t, errorx.ReasonQuotaExceeded, e.Reason())
	assert.Equal(t, QuotaTSLBytesPerTenant, e.Metadata()["quota"])
	assert.Empty(t, ErrQuotaExceeded.Metadata(), "哨兵不被修改")

	f := errorx.From(InvalidField("update_mask", "不支持"))
	assert.Equal(t, errorx.CodeInvalidArgument, f.Code())
	assert.Equal(t, "不支持", f.Metadata()["field.update_mask"])
}

func TestEventPayloadNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		p              EventPayload
		entity, action string
		aggregate      string
	}{
		{"product_changed", ProductChanged{}, "product", "changed", "product"},
		{"product_deleted", ProductDeleted{}, "product", "deleted", "product"},
		{"tsl_published", TslPublished{}, "tsl", "published", "product_tsl"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			entity, action := tt.p.EventName()
			assert.Equal(t, tt.entity, entity)
			assert.Equal(t, tt.action, action)
			assert.Equal(t, tt.aggregate, tt.p.AggregateType())
		})
	}
}
