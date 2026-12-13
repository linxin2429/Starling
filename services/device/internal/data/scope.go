package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 本文件是数据范围在数据层的部分（设计 D9）：经 iam 部门展开器展开「本部门及下级」（biz.ScopeResolver），并把已展开的过滤条件
// 编译为设备表上的 SQL 条件（列表、导出、设备集合解析在 DSL 条件之外以 AND 连接，DSL 不能放宽范围）。

// orgExpander 是部门展开能力（*iamclient.OrgExpander 实现，带缓存与 org_tree_version 失效）。
type orgExpander interface {
	ExpandFilter(ctx context.Context, f authz.ScopeFilter) (authz.ScopeFilter, error)
}

// ScopeResolver 实现 biz.ScopeResolver。
type ScopeResolver struct{ expander orgExpander }

var _ biz.ScopeResolver = (*ScopeResolver)(nil)

// NewScopeResolver 创建范围展开器；expander 通常为 iamclient.NewOrgExpander(iam 客户端)。
func NewScopeResolver(expander orgExpander) *ScopeResolver { return &ScopeResolver{expander: expander} }

// Resolve 实现 biz.ScopeResolver：只有「本部门及下级」访问 iam（缓存未命中时），其他范围原样返回。
func (r *ScopeResolver) Resolve(ctx context.Context, f authz.ScopeFilter) (authz.ScopeFilter, error) {
	out, err := r.expander.ExpandFilter(ctx, f)
	if err != nil {
		return authz.ScopeFilter{}, fmt.Errorf("展开数据范围的部门: %w", err)
	}
	return out, nil
}

// sqlExpr 是一个 SQL 条件片段及其绑定参数：片段只由本包的固定文本拼接，取值一律作为绑定参数（占位符为 ?，由 GORM 绑定；
// 切片参数经 db.Array 包装为单个数组参数）。
type sqlExpr struct {
	SQL  string
	Args []any
}

// errScopeNotResolved 表示「本部门及下级」的过滤条件未经 ScopeResolver 展开就用于生成 SQL（编程错误）。
var errScopeNotResolved = errors.New("device: 数据范围未展开下级部门")

// deviceAlias 是设备表在范围查询中的别名（与 DSL 编译的约定相同：FROM device d，设计第 5.5.2 节）。
const deviceAlias = "d"

// scopeCondition 把已展开的数据范围 f 编译为设备表（别名 d）上的条件，与 authz.ScopeFilter.Allows、biz.Visible 的判定
// 一致：全部为 TRUE；本人为 created_by 相等；部门类为 org_id 属于部门集合（未指定部门的设备不满足）；没有部门的部门类
// 范围（含没有部门的「本部门及下级」，展开器对空部门集合原样返回）与什么都看不到的范围为 FALSE。
// 租户条件与软删除条件由查询方附加。
func scopeCondition(f authz.ScopeFilter) (sqlExpr, error) {
	switch {
	case f.Unrestricted:
		return sqlExpr{SQL: "TRUE"}, nil
	case f.CreatorID != "":
		return sqlExpr{SQL: deviceAlias + ".created_by = ?", Args: []any{f.CreatorID}}, nil
	case len(f.OrgIDs) == 0:
		return sqlExpr{SQL: "FALSE"}, nil
	case f.IncludeSubOrgs:
		return sqlExpr{}, errScopeNotResolved
	}
	orgs := make([]uuid.UUID, 0, len(f.OrgIDs))
	for _, s := range f.OrgIDs {
		id, err := uuid.Parse(s)
		if err != nil {
			return sqlExpr{}, fmt.Errorf("device: 数据范围的部门 ID 非法: %w", err)
		}
		orgs = append(orgs, id)
	}
	return sqlExpr{SQL: deviceAlias + ".org_id = ANY(?)", Args: []any{db.Array(orgs)}}, nil
}
