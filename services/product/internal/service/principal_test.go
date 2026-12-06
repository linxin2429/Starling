package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/product/internal/biz"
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

func TestParseNames(t *testing.T) {
	t.Parallel()
	id := uuid.Must(uuid.NewV7())
	got, err := ParseID(id.String(), biz.ErrProductNotFound)
	require.NoError(t, err)
	assert.Equal(t, id, got)

	got, err = ParseName("products/"+id.String(), "products", biz.ErrProductNotFound)
	require.NoError(t, err)
	assert.Equal(t, id, got)

	pid, child, err := ParseChildName("products/"+id.String()+"/thingModelVersions/3", "products",
		"thingModelVersions", biz.ErrThingModelVersionNotFound)
	require.NoError(t, err)
	assert.Equal(t, id, pid)
	assert.Equal(t, "3", child)
}

func TestParseNamesErrors(t *testing.T) {
	t.Parallel()
	id := uuid.Must(uuid.NewV7()).String()
	parseID := func(s string) error {
		_, err := ParseID(s, biz.ErrProductNotFound)
		return err
	}
	parseName := func(s string) error {
		_, err := ParseName(s, "products", biz.ErrProductNotFound)
		return err
	}
	parseChild := func(s string) error {
		_, _, err := ParseChildName(s, "products", "thingModelVersions", biz.ErrThingModelVersionNotFound)
		return err
	}
	tests := []struct {
		name  string
		parse func(string) error
		in    string
		want  error
	}{
		{"id_empty", parseID, "", biz.ErrProductNotFound},
		{"id_invalid", parseID, "x", biz.ErrProductNotFound},
		{"id_nil", parseID, uuid.Nil.String(), biz.ErrProductNotFound},
		{"name_wrong_collection", parseName, "categories/" + id, biz.ErrProductNotFound},
		{"name_extra_segment", parseName, "products/" + id + "/x", biz.ErrProductNotFound},
		{"name_empty_id", parseName, "products/", biz.ErrProductNotFound},
		{"name_bare_id", parseName, id, biz.ErrProductNotFound},
		{"name_invalid_id", parseName, "products/x", biz.ErrProductNotFound},
		{"child_wrong_collection", parseChild, "products/" + id + "/topicClasses/3", biz.ErrThingModelVersionNotFound},
		{"child_invalid_parent", parseChild, "products/x/thingModelVersions/3", biz.ErrThingModelVersionNotFound},
		{"child_empty_id", parseChild, "products/" + id + "/thingModelVersions/", biz.ErrThingModelVersionNotFound},
		{"child_missing_id", parseChild, "products/" + id + "/thingModelVersions", biz.ErrThingModelVersionNotFound},
		{
			"child_extra_segment", parseChild, "products/" + id + "/thingModelVersions/3/x",
			biz.ErrThingModelVersionNotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.ErrorIs(t, tt.parse(tt.in), tt.want)
		})
	}
}
