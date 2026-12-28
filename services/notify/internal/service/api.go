// Package service 定义通知服务的北向资源接口、受限内部接口和消息消费者。
package service

import (
	"context"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// API 共享强鉴权后的入口，业务层还要核实每个资源的租户、所有权和依赖权限。
type API struct {
	v1.UnimplementedChannelServiceServer
	v1.UnimplementedContactServiceServer
	v1.UnimplementedTemplateServiceServer
	v1.UnimplementedRouteServiceServer
	v1.UnimplementedAnnouncementServiceServer
	v1.UnimplementedPreferenceServiceServer
	v1.UnimplementedInboxServiceServer
	v1.UnimplementedMyAnnouncementServiceServer
	v1.UnimplementedNotificationServiceServer
	system *biz.System
	pager  *pagination.Pager
	clock  clock.Clock
}

// New 构造九个北向资源服务。私有接口在另一服务描述中注册。
func New(system *biz.System, clk clock.Clock, key, previous string) (*API, error) {
	pager, err := pagination.NewPager(key, previous, pagination.WithPageSizeLimits(50, 500))
	if err != nil {
		return nil, err
	}
	return &API{system: system, pager: pager, clock: clk}, nil
}

func idFromName(name, collection string) (uuid.UUID, error) {
	id, err := aip.ParseName(name, collection, biz.ErrNotFound)
	if err != nil || id.Version() != 7 || name != collection+"/"+id.String() {
		return uuid.Nil, biz.ErrNotFound
	}
	return id, nil
}

func objectID(raw string) (uuid.UUID, error) {
	id, err := aip.ParseID(raw, biz.ErrNotFound)
	if err != nil || id.Version() != 7 || id.String() != raw {
		return uuid.Nil, biz.ErrNotFound
	}
	return id, nil
}

func callerKey(ctx context.Context, a biz.Actor) string {
	p, _ := principal.From(ctx)
	return pagination.FilterHash(a.TenantID.String(), a.UserID.String(),
		strconv.FormatInt(p.PermVersion, 10), strconv.FormatInt(int64(p.DataScope), 10))
}

func requestID(in proto.Message) string {
	if req, ok := in.(interface{ GetRequestId() string }); ok {
		return req.GetRequestId()
	}
	return ""
}

func callFor(system *biz.System, a biz.Actor, source, method string, in proto.Message) (biz.Call, error) {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(in)
	if err != nil {
		return biz.Call{}, errorx.InvalidField("request", "请求无法规范化")
	}
	defer clear(b)
	return system.NewCall(a, source, method, requestID(in), b)
}

func (a *API) self(ctx context.Context, name, method string, in proto.Message) (*biz.Call, error) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	if name != "notificationPreferences/"+user.UserID.String() {
		return nil, biz.ErrNotFound
	}
	c, err := callFor(a.system, user, "", method, in)
	return &c, err
}

func collection(k biz.Kind) string {
	return map[biz.Kind]string{
		biz.Template: "notificationTemplates", biz.Channel: "notificationChannels",
		biz.Contact: "notificationContacts",
		biz.Route:   "notificationRoutes", biz.Announcement: "announcements",
	}[k]
}

func nameOf(k biz.Kind, id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return collection(k) + "/" + id.String()
}

func parseOrder(order string) error {
	x := strings.ToLower(strings.Join(strings.Fields(order), " "))
	x = strings.ReplaceAll(x, ", ", ",")
	if x != "" && x != "create_time desc" && x != "create_time desc,name desc" {
		return errorx.InvalidField("order_by", "仅支持 create_time desc,name desc")
	}
	return nil
}

type listRequest interface {
	GetPageSize() int32
	GetPageToken() string
	GetFilter() string
	GetOrderBy() string
}

type configList interface {
	listRequest
	GetSkip() int32
}

func (a *API) list(ctx context.Context, k biz.Kind, in configList) ([]*biz.Resource, string, int32, error) {
	subject, err := biz.Direct(ctx, true)
	if err != nil {
		return nil, "", 0, err
	}
	if err := parseOrder(in.GetOrderBy()); err != nil {
		return nil, "", 0, err
	}
	req := pagination.Request{PageSize: in.GetPageSize(), PageToken: in.GetPageToken(), Skip: in.GetSkip()}
	pg, err := a.pager.Resolve(req, callerKey(ctx, subject), collection(k), in.GetFilter(), in.GetOrderBy())
	if err != nil {
		return nil, "", 0, err
	}
	page := pg.Listing()
	rows, total, err := a.system.List(ctx, subject, k, biz.Page{
		Filter: in.GetFilter(), Offset: int(page.Offset), Limit: int(page.Limit),
	})
	if err != nil {
		return nil, "", 0, err
	}
	rows, token, err := pagination.Finish(a.pager, pg, rows)
	return rows, token, total, err
}

func (a *API) get(ctx context.Context, k biz.Kind, name string, version int64) (*biz.Resource, error) {
	subject, err := biz.Direct(ctx, true)
	if err != nil {
		return nil, err
	}
	id, err := idFromName(name, collection(k))
	if err != nil {
		return nil, err
	}
	return a.system.Get(ctx, subject, k, biz.Reference{ID: id, Version: version})
}

func convert[T, U any](in []T, fn func(T) U) []U {
	if len(in) == 0 {
		return nil
	}
	out := make([]U, 0, len(in))
	for _, item := range in {
		out = append(out, fn(item))
	}
	return out
}

func parseList[T, U any](in []T, fn func(T) (U, error)) ([]U, error) {
	out := make([]U, 0, len(in))
	for _, item := range in {
		v, err := fn(item)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}
