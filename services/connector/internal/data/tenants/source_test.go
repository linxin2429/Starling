package tenants

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type fakeIAM struct {
	iamv1.InternalServiceClient
	request  *iamv1.ListTenantStatesRequest
	deadline time.Time
	response *iamv1.ListTenantStatesResponse
	err      error
}

func (f *fakeIAM) ListTenantStates(ctx context.Context, request *iamv1.ListTenantStatesRequest,
	_ ...grpc.CallOption,
) (*iamv1.ListTenantStatesResponse, error) {
	f.request = request
	f.deadline, _ = ctx.Deadline()
	return f.response, f.err
}

func TestList(t *testing.T) {
	t.Parallel()
	first, second := idgen.New(), idgen.New()
	f := &fakeIAM{response: &iamv1.ListTenantStatesResponse{
		TenantStates: []*iamv1.TenantState{
			{TenantId: first.String(), State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 5},
			{TenantId: second.String(), State: iamv1.Tenant_STATE_DISABLED, AggregateVersion: 1 << 62},
		},
		NextPageToken: "another",
	}}
	started := time.Now()
	got, next, err := New(f).List(t.Context(), "previous")
	require.NoError(t, err)
	require.Equal(t, int32(1000), f.request.GetPageSize())
	require.Equal(t, "previous", f.request.GetPageToken())
	require.False(t, f.deadline.Before(started.Add(5*time.Second)))
	require.False(t, f.deadline.After(time.Now().Add(5*time.Second)))
	require.Equal(t, "another", next)
	require.Equal(t, []biz.Tenant{
		{ID: first, Enabled: true, Version: 5},
		{ID: second, Enabled: false, Version: 1 << 62},
	}, got)
	short, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	deadline, _ := short.Deadline()
	f.err = errors.New("iam unavailable")
	_, _, err = New(f).List(short, "")
	require.ErrorIs(t, err, f.err)
	require.Equal(t, deadline, f.deadline)
}

func TestInvalidPage(t *testing.T) {
	t.Parallel()
	id := idgen.NewString()
	valid := &iamv1.TenantState{TenantId: id, State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 1}
	for name, record := range map[string]*iamv1.TenantState{
		"nil":        nil,
		"nil id":     {TenantId: uuid.Nil.String(), State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 1},
		"compact id": {TenantId: idgen.Compact(idgen.New()), State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 1},
		"id":         {TenantId: "wrong", State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 1},
		"state":      {TenantId: id, State: 42, AggregateVersion: 1},
		"version":    {TenantId: id, State: iamv1.Tenant_STATE_ACTIVE},
	} {
		t.Run(name, func(t *testing.T) {
			client := &fakeIAM{response: &iamv1.ListTenantStatesResponse{
				TenantStates: []*iamv1.TenantState{valid, record}, NextPageToken: "must-not-advance",
			}}
			rows, next, err := New(client).List(t.Context(), "")
			require.Error(t, err)
			require.Nil(t, rows)
			require.Empty(t, next)
		})
	}
	for _, resp := range []*iamv1.ListTenantStatesResponse{nil, {TenantStates: make([]*iamv1.TenantState, pageSize+1)}} {
		_, _, err := New(&fakeIAM{response: resp}).List(t.Context(), "")
		require.Error(t, err)
	}
}
