package service

import (
	"context"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/pagination"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// MenuService 实现 iot.iam.v1.MenuService（平台目录只读）。可见性规则在 biz；显示名的语言取请求 metadata
// accept-language（grpcx.Languages，缺省 zh-CN）。
type MenuService struct {
	iamv1.UnimplementedMenuServiceServer

	menus *biz.MenuReader
	pager *Pager
}

// NewMenuService 创建菜单服务。
func NewMenuService(menus *biz.MenuReader, pager *Pager) *MenuService {
	return &MenuService{menus: menus, pager: pager}
}

// GetMenu 实现 MenuService。
func (s *MenuService) GetMenu(ctx context.Context, req *iamv1.GetMenuRequest) (*iamv1.Menu, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	code, err := menuParseName(req.GetName())
	if err != nil {
		return nil, err
	}
	m, err := s.menus.GetMenu(ctx, caller.TenantID, code)
	if err != nil {
		return nil, err
	}
	return MenuToProto(&m, grpcx.Languages(ctx)[0]), nil
}

// ListMenus 实现 MenuService：在租户可见的节点（按 depth、sort_order 排序）上应用过滤，再按 offset 分页。
func (s *MenuService) ListMenus(ctx context.Context, req *iamv1.ListMenusRequest) (*iamv1.ListMenusResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	conds, err := ParseFilter(req.GetFilter(), menuFilterFields)
	if err != nil {
		return nil, err
	}
	match, err := menuMatcher(conds)
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken()},
		"menus", caller.TenantID.String(), req.GetFilter())
	if err != nil {
		return nil, err
	}
	all, err := s.menus.ListMenus(ctx, caller.TenantID)
	if err != nil {
		return nil, err
	}
	var matched []*biz.Menu
	for i := range all {
		if match(&all[i]) {
			matched = append(matched, &all[i])
		}
	}
	p := page.Biz()
	start := min(int(p.Offset), len(matched))
	rows, next, err := Finish(s.pager, page, matched[start:min(start+int(p.Limit), len(matched))])
	if err != nil {
		return nil, err
	}
	lang := grpcx.Languages(ctx)[0]
	resp := &iamv1.ListMenusResponse{Menus: make([]*iamv1.Menu, 0, len(rows)), NextPageToken: next}
	for _, m := range rows {
		resp.Menus = append(resp.Menus, MenuToProto(m, lang))
	}
	return resp, nil
}
