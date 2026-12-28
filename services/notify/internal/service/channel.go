package service

import (
	"context"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// CreateChannel 新建渠道草稿。
func (a *API) CreateChannel(ctx context.Context, in *v1.CreateChannelRequest) (*v1.Channel, error) {
	r, err := a.write(ctx, biz.Channel, "create",
		v1.ChannelService_CreateChannel_FullMethodName, in, in.GetChannel())
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}

// GetChannel 读取渠道头或指定发布版本。
func (a *API) GetChannel(ctx context.Context, in *v1.GetChannelRequest) (*v1.Channel, error) {
	r, err := a.get(ctx, biz.Channel, in.GetName(), in.GetRevision())
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}

// ListChannels 分页读取可见的渠道配置。
func (a *API) ListChannels(ctx context.Context, in *v1.ListChannelsRequest) (*v1.ListChannelsResponse, error) {
	rows, next, total, err := a.list(ctx, biz.Channel, in)
	if err != nil {
		return nil, err
	}
	return &v1.ListChannelsResponse{
		Channels: convert(rows, channelView), NextPageToken: next,
		TotalSize: total,
	}, nil
}

// UpdateChannel 按字段掩码修改渠道草稿。
func (a *API) UpdateChannel(ctx context.Context, in *v1.UpdateChannelRequest) (*v1.Channel, error) {
	r, err := a.write(ctx, biz.Channel, "update",
		v1.ChannelService_UpdateChannel_FullMethodName, in, in.GetChannel())
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}

// DeleteChannel 软删除无引用的渠道并返回墓碑。
func (a *API) DeleteChannel(ctx context.Context, in *v1.DeleteChannelRequest) (*v1.Channel, error) {
	r, err := a.write(ctx, biz.Channel, "delete",
		v1.ChannelService_DeleteChannel_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}

// SubmitChannel 冻结渠道候选内容并送审。
func (a *API) SubmitChannel(ctx context.Context, in *v1.SubmitChannelRequest) (*v1.Channel, error) {
	r, err := a.write(ctx, biz.Channel, "submit",
		v1.ChannelService_SubmitChannel_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}

// PublishChannel 核实渠道摘要和审批人后发布。
func (a *API) PublishChannel(ctx context.Context, in *v1.PublishChannelRequest) (*v1.Channel, error) {
	r, err := a.write(ctx, biz.Channel, "publish",
		v1.ChannelService_PublishChannel_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}

// RejectChannel 将待审渠道退回草稿。
func (a *API) RejectChannel(ctx context.Context, in *v1.RejectChannelRequest) (*v1.Channel, error) {
	r, err := a.write(ctx, biz.Channel, "reject",
		v1.ChannelService_RejectChannel_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}

// DisableChannel 停用渠道的指定版本或全部版本。
func (a *API) DisableChannel(ctx context.Context, in *v1.DisableChannelRequest) (*v1.Channel, error) {
	r, err := a.write(ctx, biz.Channel, "disable",
		v1.ChannelService_DisableChannel_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}

// RotateChannelSecret 为同一渠道账号创建轮密候选。
func (a *API) RotateChannelSecret(ctx context.Context, in *v1.RotateChannelSecretRequest) (*v1.Channel, error) {
	r, err := a.write(ctx, biz.Channel, "rotateSecret",
		v1.ChannelService_RotateChannelSecret_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return channelView(r), nil
}
