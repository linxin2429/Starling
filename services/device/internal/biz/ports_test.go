package biz

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestNodeType(t *testing.T) {
	t.Parallel()
	tests := []struct {
		nodeType    NodeType
		name        string
		registrable bool
	}{
		{NodeTypeDirect, "direct", true},
		{NodeTypeGateway, "gateway", true},
		{NodeTypeSubDevice, "sub_device", true},
		{NodeTypeEdge, "edge", false},
		{NodeTypeVideo, "video", false},
		{NodeType(0), "unspecified", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.name, tt.nodeType.String())
			assert.Equal(t, tt.registrable, tt.nodeType.Registrable())
		})
	}
}

func TestCreatedBy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		p    *principal.Principal
		want string
	}{
		{"user", &principal.Principal{Type: principal.TypeUser, ID: "u1"}, "user:u1"},
		{"app", &principal.Principal{Type: principal.TypeApp, ID: "a1"}, "app:a1"},
		{"service", &principal.Principal{Type: principal.TypeService, ID: "product"}, "system:product"},
		{"unknown_type", &principal.Principal{ID: "x"}, "system:device"},
		{"no_principal", nil, "system:device"},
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
	assert.Equal(t, &Actor{Type: principal.TypeService, ID: "device", DisplayName: "device"}, SystemActor(ServiceName))
}

func TestEventNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		payload EventPayload
		action  string
	}{
		{DeviceChanged{}, "changed"},
		{DeviceAccessRevoked{}, "access_revoked"},
		{DeviceDeleted{}, "deleted"},
	}
	for _, tt := range tests {
		t.Run(tt.action, func(t *testing.T) {
			t.Parallel()
			entity, action := tt.payload.EventName()
			assert.Equal(t, "device", entity)
			assert.Equal(t, tt.action, action)
			assert.Equal(t, "device", tt.payload.AggregateType())
		})
	}
}

func TestErrorHelpers(t *testing.T) {
	t.Parallel()
	e := QuotaExceeded(QuotaDevicesPerTenant)
	assert.Equal(t, errorx.CodeResourceExhausted, e.Code())
	assert.Equal(t, errorx.ReasonQuotaExceeded, e.Reason())
	assert.Equal(t, "devices_per_tenant", e.Metadata()["quota"])
	assert.Len(t, Quotas, 6)

	tests := []struct {
		name  string
		after time.Duration
		want  string
	}{
		{"zero_rounds_up", 0, "1"},
		{"sub_millisecond", 10 * time.Microsecond, "1"},
		{"exact", 250 * time.Millisecond, "250"},
		{"fraction", 1500*time.Microsecond + 1, "2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := RateLimited(tt.after)
			assert.Equal(t, errorx.ReasonRateLimited, e.Reason())
			assert.Equal(t, errorx.CodeResourceExhausted, e.Code())
			assert.Equal(t, tt.want, e.Metadata()["retry_after_ms"])
		})
	}
	f := InvalidField("tags.region", "保留前缀")
	assert.Equal(t, errorx.CodeInvalidArgument, f.Code())
	assert.Equal(t, "保留前缀", f.Metadata()["field.tags.region"])
}
