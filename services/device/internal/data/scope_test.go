package data

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

var (
	scopeDeptA     = uuid.MustParse("0193a1b2-0000-7000-8000-00000000000a")
	scopeDeptB     = uuid.MustParse("0193a1b2-0000-7000-8000-00000000000b")
	scopeDeptChild = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000a1")
)

// fakeExpander 把「本部门及下级」的部门 A 展开为 A 与其下级，记录调用次数；与 iamclient.OrgExpander 相同，部门集合为空时
// 原样返回。
type fakeExpander struct {
	calls int
	err   error
}

func (f *fakeExpander) ExpandFilter(_ context.Context, sf authz.ScopeFilter) (authz.ScopeFilter, error) {
	f.calls++
	if f.err != nil {
		return authz.ScopeFilter{}, f.err
	}
	if sf.IncludeSubOrgs && len(sf.OrgIDs) > 0 {
		sf.OrgIDs, sf.IncludeSubOrgs = append(sf.OrgIDs, scopeDeptChild.String()), false
	}
	return sf, nil
}

// TestScopeConditionFiveScopes 覆盖数据范围 SQL：全部、本部门及下级（展开后）、本部门、自定义、本人，以及什么都看不到的范围。
func TestScopeConditionFiveScopes(t *testing.T) {
	t.Parallel()
	creator := "user:0193a1b2-0000-7000-8000-000000000101"
	tests := []struct {
		name     string
		scope    principal.DataScope
		orgs     []uuid.UUID
		wantSQL  string
		wantOrgs []uuid.UUID
		wantArg  any
	}{
		{name: "all", scope: principal.ScopeAll, wantSQL: "TRUE"},
		{
			name: "org_and_below", scope: principal.ScopeOrgAndBelow, orgs: []uuid.UUID{scopeDeptA},
			wantSQL: "d.org_id = ANY(?)", wantOrgs: []uuid.UUID{scopeDeptA, scopeDeptChild},
		},
		{
			name: "org", scope: principal.ScopeOrg, orgs: []uuid.UUID{scopeDeptA},
			wantSQL: "d.org_id = ANY(?)", wantOrgs: []uuid.UUID{scopeDeptA},
		},
		{
			name: "custom", scope: principal.ScopeCustom, orgs: []uuid.UUID{scopeDeptA, scopeDeptB},
			wantSQL: "d.org_id = ANY(?)", wantOrgs: []uuid.UUID{scopeDeptA, scopeDeptB},
		},
		{name: "self", scope: principal.ScopeSelf, wantSQL: "d.created_by = ?", wantArg: creator},
		{name: "unspecified", scope: principal.ScopeUnspecified, orgs: []uuid.UUID{scopeDeptA}, wantSQL: "FALSE"},
		{name: "department_scope_without_departments", scope: principal.ScopeOrg, wantSQL: "FALSE"},
		{name: "org_and_below_without_departments", scope: principal.ScopeOrgAndBelow, wantSQL: "FALSE"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			snap := biz.ScopeSnapshot{DataScope: tt.scope, Creator: creator}
			for _, o := range tt.orgs {
				snap.DepartmentIDs = append(snap.DepartmentIDs, o.String())
			}
			f, err := snap.Filter(testTenant)
			require.NoError(t, err)
			exp := &fakeExpander{}
			resolved, err := NewScopeResolver(exp).Resolve(context.Background(), f)
			require.NoError(t, err)
			got, err := scopeCondition(resolved)
			require.NoError(t, err)
			assert.Equal(t, tt.wantSQL, got.SQL)
			switch {
			case tt.wantOrgs != nil:
				require.Len(t, got.Args, 1)
				arr, ok := got.Args[0].(pgtype.Array[uuid.UUID])
				require.True(t, ok, "部门集合经 db.Array 包装为单个数组参数")
				assert.Equal(t, tt.wantOrgs, arr.Elements)
				assert.True(t, arr.Valid)
			case tt.wantArg != nil:
				assert.Equal(t, []any{tt.wantArg}, got.Args)
			default:
				assert.Empty(t, got.Args)
			}
		})
	}
}

func TestScopeConditionErrors(t *testing.T) {
	t.Parallel()
	_, err := scopeCondition(authz.ScopeFilter{OrgIDs: []string{scopeDeptA.String()}, IncludeSubOrgs: true})
	require.ErrorIs(t, err, errScopeNotResolved, "未展开的本部门及下级不能生成 SQL")
	_, err = scopeCondition(authz.ScopeFilter{OrgIDs: []string{"not-a-uuid"}})
	require.Error(t, err)

	boom := errorx.Unavailable(errorx.ReasonUnavailable, "iam 不可用")
	_, err = NewScopeResolver(&fakeExpander{err: boom}).Resolve(context.Background(),
		authz.ScopeFilter{OrgIDs: []string{scopeDeptA.String()}, IncludeSubOrgs: true})
	require.ErrorIs(t, err, boom)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "iam 的错误类别原样保留")
	assert.False(t, errors.Is(err, errScopeNotResolved))
}
