package iamclient

import (
	"context"
	"slices"
	"uuid"

	"buf.build/go/protovalidate"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// ResolveNotificationRecipients 仅由 notify 内侧调用。仅返回通过租户、范围和最少字段检查的本批用户。
// 不缓存联系方式。调用方仍需比对原收件人版本、身份和指纹，不能复用旧快照。
func (c *Client) ResolveNotificationRecipients(ctx context.Context, req *iamv1.ResolveNotificationRecipientsRequest,
) (*iamv1.ResolveNotificationRecipientsResponse, error) {
	ctx, cancel := context.WithTimeout(asService(ctx), GrantTimeout)
	defer cancel()
	if req == nil || protovalidate.Validate(req) != nil {
		return nil, errorx.InvalidField("selectors", "收件人请求无效")
	}
	resp, err := c.rpc.ResolveNotificationRecipients(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validRecipients(req, resp) {
		return nil, errorx.Unavailable(errorx.ReasonUnavailable, "收件人解析响应不完整或不一致")
	}
	return resp, nil
}

func validRecipients(req *iamv1.ResolveNotificationRecipientsRequest, r *iamv1.ResolveNotificationRecipientsResponse,
) bool {
	if r.GetTenantId() != req.GetTenantId() || r.GetTenantEpoch() <= 0 || len(r.GetRecipients()) > 500 ||
		!r.GetEnabled() && len(r.GetRecipients()) != 0 {
		return false
	}
	only := make(map[string]struct{}, len(req.GetOnlyUserIds()))
	for _, id := range req.GetOnlyUserIds() {
		only[id] = struct{}{}
	}
	var prev string
	for _, rec := range r.GetRecipients() {
		if !validRecipientID(rec.GetUserId()) || rec.GetUserId() <= prev || rec.GetRevision() <= 0 ||
			!validMatches(req.GetSelectors(), rec) || !validFields(req.GetRequestedFields(), rec) {
			return false
		}
		if _, ok := only[rec.GetUserId()]; len(only) > 0 && !ok {
			return false
		}
		prev = rec.GetUserId()
	}
	return true
}

func validRecipientID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil() && id.String() == raw
}

func validMatches(selectors []*iamv1.RecipientSelector, rec *iamv1.NotificationRecipient) bool {
	indexes := rec.GetMatchedSelectorIndexes()
	if len(indexes) == 0 || len(indexes) > len(selectors) || !slices.IsSorted(indexes) {
		return false
	}
	for i, index := range indexes {
		if index < 0 || int(index) >= len(selectors) || (i > 0 && index == indexes[i-1]) {
			return false
		}
		if user := selectors[index].GetUserId(); user != "" && user != rec.GetUserId() {
			return false
		}
	}
	return true
}

func validFields(fields iamv1.RecipientFields, rec *iamv1.NotificationRecipient) bool {
	switch fields {
	case iamv1.RecipientFields_RECIPIENT_FIELDS_NONE:
		return rec.GetAvailable() && rec.GetEmail() == "" && rec.GetPhone() == ""
	case iamv1.RecipientFields_RECIPIENT_FIELDS_EMAIL:
		return rec.GetPhone() == "" && rec.GetAvailable() == (rec.GetEmail() != "")
	case iamv1.RecipientFields_RECIPIENT_FIELDS_PHONE:
		return rec.GetEmail() == "" && rec.GetAvailable() == (rec.GetPhone() != "")
	default:
		return false
	}
}
