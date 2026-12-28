package service

import (
	"context"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// CreateNotificationRoute 新建路由草稿。
func (a *API) CreateNotificationRoute(ctx context.Context,
	in *v1.CreateNotificationRouteRequest,
) (*v1.NotificationRoute, error) {
	r, err := a.write(ctx, biz.Route, "create",
		v1.RouteService_CreateNotificationRoute_FullMethodName, in, in.GetNotificationRoute())
	if err != nil {
		return nil, err
	}
	return routeView(r), nil
}

// GetNotificationRoute 读取路由头或指定发布版本。
func (a *API) GetNotificationRoute(ctx context.Context,
	in *v1.GetNotificationRouteRequest,
) (*v1.NotificationRoute, error) {
	r, err := a.get(ctx, biz.Route, in.GetName(), in.GetRevision())
	if err != nil {
		return nil, err
	}
	return routeView(r), nil
}

// ListNotificationRoutes 分页读取可见的路由配置。
func (a *API) ListNotificationRoutes(ctx context.Context,
	in *v1.ListNotificationRoutesRequest,
) (*v1.ListNotificationRoutesResponse, error) {
	rows, next, total, err := a.list(ctx, biz.Route, in)
	if err != nil {
		return nil, err
	}
	return &v1.ListNotificationRoutesResponse{NotificationRoutes: convert(rows,
		routeView), NextPageToken: next, TotalSize: total}, nil
}

// UpdateNotificationRoute 按字段掩码修改路由草稿。
func (a *API) UpdateNotificationRoute(ctx context.Context,
	in *v1.UpdateNotificationRouteRequest,
) (*v1.NotificationRoute, error) {
	r, err := a.write(ctx, biz.Route, "update",
		v1.RouteService_UpdateNotificationRoute_FullMethodName, in, in.GetNotificationRoute())
	if err != nil {
		return nil, err
	}
	return routeView(r), nil
}

// DeleteNotificationRoute 软删除无引用的路由并返回墓碑。
func (a *API) DeleteNotificationRoute(ctx context.Context,
	in *v1.DeleteNotificationRouteRequest,
) (*v1.NotificationRoute, error) {
	r, err := a.write(ctx, biz.Route, "delete",
		v1.RouteService_DeleteNotificationRoute_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return routeView(r), nil
}

// SubmitNotificationRoute 冻结路由候选内容并送审。
func (a *API) SubmitNotificationRoute(ctx context.Context,
	in *v1.SubmitNotificationRouteRequest,
) (*v1.NotificationRoute, error) {
	r, err := a.write(ctx, biz.Route, "submit",
		v1.RouteService_SubmitNotificationRoute_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return routeView(r), nil
}

// PublishNotificationRoute 核实路由摘要和审批人后发布。
func (a *API) PublishNotificationRoute(ctx context.Context,
	in *v1.PublishNotificationRouteRequest,
) (*v1.NotificationRoute, error) {
	r, err := a.write(ctx, biz.Route, "publish",
		v1.RouteService_PublishNotificationRoute_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return routeView(r), nil
}

// RejectNotificationRoute 将待审路由退回草稿。
func (a *API) RejectNotificationRoute(ctx context.Context,
	in *v1.RejectNotificationRouteRequest,
) (*v1.NotificationRoute, error) {
	r, err := a.write(ctx, biz.Route, "reject",
		v1.RouteService_RejectNotificationRoute_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return routeView(r), nil
}

// DisableNotificationRoute 停用路由的指定版本或全部版本。
func (a *API) DisableNotificationRoute(ctx context.Context,
	in *v1.DisableNotificationRouteRequest,
) (*v1.NotificationRoute, error) {
	r, err := a.write(ctx, biz.Route, "disable",
		v1.RouteService_DisableNotificationRoute_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	return routeView(r), nil
}
