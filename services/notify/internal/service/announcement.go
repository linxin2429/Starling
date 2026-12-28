package service

import (
	"context"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// CreateAnnouncement 新建公告草稿。
func (a *API) CreateAnnouncement(ctx context.Context, in *v1.CreateAnnouncementRequest) (*v1.Announcement, error) {
	r, err := a.write(ctx, biz.Announcement, "create",
		v1.AnnouncementService_CreateAnnouncement_FullMethodName, in, in.GetAnnouncement())
	if err != nil {
		return nil, err
	}
	return announcementView(r), nil
}

// GetAnnouncement 读取公告头或指定发布版本。
func (a *API) GetAnnouncement(ctx context.Context, in *v1.GetAnnouncementRequest) (*v1.Announcement, error) {
	r, err := a.get(ctx, biz.Announcement, in.GetName(), in.GetRevision())
	if err != nil {
		return nil, err
	}
	return announcementView(r), nil
}

// ListAnnouncements 分页读取可见的公告配置。
func (a *API) ListAnnouncements(ctx context.Context,
	in *v1.ListAnnouncementsRequest,
) (*v1.ListAnnouncementsResponse, error) {
	rows, next, total, err := a.list(ctx, biz.Announcement, in)
	if err != nil {
		return nil, err
	}
	return &v1.ListAnnouncementsResponse{
		Announcements: convert(rows, announcementView),
		NextPageToken: next, TotalSize: total,
	}, nil
}

// UpdateAnnouncement 按字段掩码修改公告草稿。
func (a *API) UpdateAnnouncement(ctx context.Context, in *v1.UpdateAnnouncementRequest) (*v1.Announcement, error) {
	r, err := a.write(ctx, biz.Announcement, "update",
		v1.AnnouncementService_UpdateAnnouncement_FullMethodName, in, in.GetAnnouncement())
	if err != nil {
		return nil, err
	}
	return announcementView(r), nil
}

// DeleteAnnouncement 软删除无引用的公告并返回墓碑。
func (a *API) DeleteAnnouncement(ctx context.Context, in *v1.DeleteAnnouncementRequest) (*v1.Announcement, error) {
	r, err := a.write(ctx, biz.Announcement, "delete",
		v1.AnnouncementService_DeleteAnnouncement_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return announcementView(r), nil
}

// SubmitAnnouncement 冻结公告候选内容并送审。
func (a *API) SubmitAnnouncement(ctx context.Context, in *v1.SubmitAnnouncementRequest) (*v1.Announcement, error) {
	r, err := a.write(ctx, biz.Announcement, "submit",
		v1.AnnouncementService_SubmitAnnouncement_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return announcementView(r), nil
}

// PublishAnnouncement 核实公告摘要和审批人后发布。
func (a *API) PublishAnnouncement(ctx context.Context, in *v1.PublishAnnouncementRequest) (*v1.Announcement, error) {
	r, err := a.write(ctx, biz.Announcement, "publish",
		v1.AnnouncementService_PublishAnnouncement_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return announcementView(r), nil
}

// RejectAnnouncement 将待审公告退回草稿。
func (a *API) RejectAnnouncement(ctx context.Context, in *v1.RejectAnnouncementRequest) (*v1.Announcement, error) {
	r, err := a.write(ctx, biz.Announcement, "reject",
		v1.AnnouncementService_RejectAnnouncement_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return announcementView(r), nil
}

// WithdrawAnnouncement 撤回计划或展示中的公告。
func (a *API) WithdrawAnnouncement(ctx context.Context, in *v1.WithdrawAnnouncementRequest) (*v1.Announcement, error) {
	r, err := a.write(ctx, biz.Announcement, "withdraw",
		v1.AnnouncementService_WithdrawAnnouncement_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return announcementView(r), nil
}
