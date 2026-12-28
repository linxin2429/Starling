package service

import (
	"encoding/json/v2"
	"math"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
)

type managementList interface {
	GetFilter() string
	GetOrderBy() string
	GetPageToken() string
	GetPageSize() int32
	GetSkip() int32
}

func managementQuery(p *pagination.Pager, r managementList, g grant.Snapshot, collection string,
	fields map[string]listing.FilterField,
) (listing.Query, *pagination.Page, error) {
	if len(r.GetFilter()) > 1024 || len(r.GetOrderBy()) > 64 {
		return listing.Query{}, nil, errorx.InvalidField("filter", "查询条件过长")
	}
	filters, err := listing.ParseFilter(r.GetFilter(), fields)
	if err != nil {
		return listing.Query{}, nil, err
	}
	order, err := listing.ParseOrderBy(r.GetOrderBy(), "create_time")
	if err != nil {
		return listing.Query{}, nil, err
	}
	scope, err := json.Marshal(g.Scope, json.Deterministic(true))
	if err != nil {
		return listing.Query{}, nil, errorx.InvalidField("scope", "数据范围不可用")
	}
	page, err := p.Resolve(pagination.Request{
		PageSize: r.GetPageSize(), PageToken: r.GetPageToken(),
		Skip: r.GetSkip(),
	},
		collection, g.TenantID.String(), g.Creator(), string(scope), r.GetFilter(), r.GetOrderBy())
	if err != nil {
		return listing.Query{}, nil, err
	}
	return listing.Query{Filter: filters, OrderBy: order, Page: page.Listing()}, page, nil
}

func totalSize(n int64) int32 { return int32(min(max(n, 0), math.MaxInt32)) }
