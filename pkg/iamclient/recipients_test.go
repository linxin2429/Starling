package iamclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func newRecipients() (*iamv1.ResolveNotificationRecipientsRequest, *iamv1.ResolveNotificationRecipientsResponse) {
	return &iamv1.ResolveNotificationRecipientsRequest{
		TenantId: tenantA,
		Selectors: []*iamv1.RecipientSelector{
			{Selector: &iamv1.RecipientSelector_UserId{UserId: grantUser}},
			{Selector: &iamv1.RecipientSelector_DepartmentId{DepartmentId: deptA}, IncludeDescendants: true},
		},
		RequestedFields: iamv1.RecipientFields_RECIPIENT_FIELDS_EMAIL,
		OnlyUserIds:     []string{grantUser},
	}, &iamv1.ResolveNotificationRecipientsResponse{
		TenantId: tenantA, Enabled: true, TenantEpoch: 1,
		Recipients: []*iamv1.NotificationRecipient{
			{UserId: grantUser, Revision: 5, MatchedSelectorIndexes: []int32{0, 1}, Available: true, Email: "a@example.org"},
		},
	}
}

func TestRecipientBoundaries(t *testing.T) {
	t.Parallel()
	req, resp := newRecipients()
	rpc := &checkRPC{recipients: resp}
	c := Client{rpc: rpc}
	ctx := principal.WithToken(t.Context(), "user")
	got, err := c.ResolveNotificationRecipients(ctx, req)
	require.NoError(t, err)
	require.Len(t, got.GetRecipients(), 1)
	resp.Recipients[0].Available = false
	resp.Recipients[0].Email = ""
	_, err = c.ResolveNotificationRecipients(ctx, req)
	require.NoError(t, err)
	req.RequestedFields = iamv1.RecipientFields_RECIPIENT_FIELDS_PHONE
	_, err = c.ResolveNotificationRecipients(ctx, req)
	require.NoError(t, err)
	req.RequestedFields = iamv1.RecipientFields_RECIPIENT_FIELDS_NONE
	resp.Recipients[0].Available = true
	_, err = c.ResolveNotificationRecipients(ctx, req)
	require.NoError(t, err)
	rpc.err = context.DeadlineExceeded
	_, err = c.ResolveNotificationRecipients(ctx, req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	rpc.err = nil
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = c.ResolveNotificationRecipients(canceled, req)
	require.ErrorIs(t, err, context.Canceled)
	req.Selectors[0].IncludeDescendants = true
	_, err = c.ResolveNotificationRecipients(ctx, req)
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestRecipientContract(t *testing.T) {
	t.Parallel()
	cases := map[string]func(*iamv1.ResolveNotificationRecipientsResponse){
		"租户变化": func(r *iamv1.ResolveNotificationRecipientsResponse) { r.TenantId = deptA },
		"超出上限": func(r *iamv1.ResolveNotificationRecipientsResponse) {
			r.Recipients = make([]*iamv1.NotificationRecipient, 501)
		},
		"失效":  func(r *iamv1.ResolveNotificationRecipientsResponse) { r.Enabled = false },
		"无来源": func(r *iamv1.ResolveNotificationRecipientsResponse) { r.Recipients[0].MatchedSelectorIndexes = nil },
		"错误下标": func(r *iamv1.ResolveNotificationRecipientsResponse) {
			r.Recipients[0].MatchedSelectorIndexes = []int32{2}
		},
		"用户来源不符": func(r *iamv1.ResolveNotificationRecipientsResponse) { r.Recipients[0].UserId = grantApp },
		"重试集合扩大": func(r *iamv1.ResolveNotificationRecipientsResponse) {
			r.Recipients[0].UserId = grantApp
			r.Recipients[0].MatchedSelectorIndexes = []int32{1}
		},
		"重复": func(r *iamv1.ResolveNotificationRecipientsResponse) {
			r.Recipients = append(r.Recipients, r.Recipients[0])
		},
		"超范围字段": func(r *iamv1.ResolveNotificationRecipientsResponse) { r.Recipients[0].Phone = "unexpected" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			req, resp := newRecipients()
			change(resp)
			c := Client{rpc: &checkRPC{recipients: resp}}
			res, err := c.ResolveNotificationRecipients(t.Context(), req)
			require.Nil(t, res)
			require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
		})
	}
}
