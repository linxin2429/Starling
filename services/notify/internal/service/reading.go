package service

import (
	"context"

	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
)

func inboxView(m *biz.InboxMessage) *v1.InboxMessage {
	return &v1.InboxMessage{
		Name: "inboxMessages/" + m.ID.String(), Title: m.Title, Body: m.Body,
		Category: categoryType(m.Category),
		ReadTime: mapping.Timestamp(m.ReadAt), DeleteTime: mapping.Timestamp(m.DeletedAt), Revision: m.Revision,
		CreateTime: mapping.Timestamp(m.CreatedAt), UpdateTime: mapping.Timestamp(m.UpdatedAt),
	}
}

// GetInboxMessage 不改变已读状态。越权、已删除或已过期统一不可见。
func (a *API) GetInboxMessage(ctx context.Context, in *v1.GetInboxMessageRequest) (*v1.InboxMessage, error) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	id, err := idFromName(in.GetName(), "inboxMessages")
	if err != nil {
		return nil, err
	}
	m, err := a.system.Inbox(ctx, user, id)
	if err != nil {
		return nil, err
	}
	return inboxView(m), nil
}

// ListInboxMessages 用本人和保留时间范围绑定游标列出未删除消息。
func (a *API) ListInboxMessages(ctx context.Context,
	in *v1.ListInboxMessagesRequest,
) (*v1.ListInboxMessagesResponse, error) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	c, err := a.page(ctx, user, "inboxMessages", in)
	if err != nil {
		return nil, err
	}
	msgs, err := a.system.Inboxes(ctx, user, c.Page)
	if err != nil {
		return nil, err
	}
	rows, next, err := finish(c, convert(msgs, inboxView))
	if err != nil {
		return nil, err
	}
	return &v1.ListInboxMessagesResponse{InboxMessages: rows, NextPageToken: next}, nil
}

func (a *API) changeInbox(ctx context.Context, in proto.Message, name, method string,
	remove bool,
) (*v1.InboxMessage, error) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	id, err := idFromName(name, "inboxMessages")
	if err != nil {
		return nil, err
	}
	call, err := callFor(a.system, user, "", method, in)
	if err != nil {
		return nil, err
	}
	m, err := a.system.MarkInbox(ctx, &call, id, remove)
	if err != nil {
		return nil, err
	}
	return inboxView(m), nil
}

// MarkInboxMessageRead 标记本人消息已读，重复调用保留首次阅读时间。
func (a *API) MarkInboxMessageRead(ctx context.Context, in *v1.MarkInboxMessageReadRequest) (*v1.InboxMessage, error) {
	return a.changeInbox(ctx, in, in.GetName(), v1.InboxService_MarkInboxMessageRead_FullMethodName, false)
}

// DeleteInboxMessage 清除正文，保留不可恢复的投递墓碑。
func (a *API) DeleteInboxMessage(ctx context.Context, in *v1.DeleteInboxMessageRequest) (*v1.InboxMessage, error) {
	return a.changeInbox(ctx, in, in.GetName(), v1.InboxService_DeleteInboxMessage_FullMethodName, true)
}

// CountUnreadInboxMessages 统计未读消息与仍可见的未读公告。
func (a *API) CountUnreadInboxMessages(ctx context.Context, _ *v1.CountUnreadInboxMessagesRequest) (
	*v1.CountUnreadInboxMessagesResponse, error,
) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	msgs, ann, at, err := a.system.Unread(ctx, user)
	if err != nil {
		return nil, err
	}
	return &v1.CountUnreadInboxMessagesResponse{
		UnreadCount: msgs, AnnouncementCount: ann, ReadTime: mapping.Timestamp(at),
	}, nil
}

func readerView(m *biz.AnnouncementView) *v1.MyAnnouncement {
	return &v1.MyAnnouncement{
		Name: "myAnnouncements/" + m.ID.String(), Title: m.Title, Body: m.Body, Locale: m.Locale,
		StartTime: mapping.Timestamp(m.StartAt), EndTime: mapping.Timestamp(m.EndAt),
		ReadTime: mapping.Timestamp(m.ReadAt),
		Revision: m.Version, CreateTime: mapping.Timestamp(m.CreatedAt), UpdateTime: mapping.
				Timestamp(m.UpdatedAt),
	}
}

// GetMyAnnouncement 按当前受众授权读取公告的个人视图。
func (a *API) GetMyAnnouncement(ctx context.Context, in *v1.GetMyAnnouncementRequest) (*v1.MyAnnouncement, error) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	id, err := idFromName(in.GetName(), "myAnnouncements")
	if err != nil {
		return nil, err
	}
	item, err := a.system.Announcement(ctx, user, id)
	if err != nil {
		return nil, err
	}
	return readerView(item), nil
}

// ListMyAnnouncements 列出可见的共享与定向公告，不展开受众信息。
func (a *API) ListMyAnnouncements(ctx context.Context,
	in *v1.ListMyAnnouncementsRequest,
) (*v1.ListMyAnnouncementsResponse, error) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	c, err := a.page(ctx, user, "myAnnouncements", in)
	if err != nil {
		return nil, err
	}
	msgs, err := a.system.Announcements(ctx, user, c.Page)
	if err != nil {
		return nil, err
	}
	rows, next, err := finish(c, convert(msgs, readerView))
	if err != nil {
		return nil, err
	}
	return &v1.ListMyAnnouncementsResponse{MyAnnouncements: rows, NextPageToken: next}, nil
}

// MarkMyAnnouncementRead 仅追加一次本人读标记。
func (a *API) MarkMyAnnouncementRead(ctx context.Context,
	in *v1.MarkMyAnnouncementReadRequest,
) (*v1.MyAnnouncement, error) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	id, err := idFromName(in.GetName(), "myAnnouncements")
	if err != nil {
		return nil, err
	}
	call, err := callFor(a.system, user, "", v1.MyAnnouncementService_MarkMyAnnouncementRead_FullMethodName, in)
	if err != nil {
		return nil, err
	}
	item, err := a.system.MarkAnnouncement(ctx, &call, id)
	if err != nil {
		return nil, err
	}
	return readerView(item), nil
}
