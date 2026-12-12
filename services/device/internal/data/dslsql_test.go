package data

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

var (
	dslProduct = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000f1")
	dslStatic  = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000a1")
	dslDynamic = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000a2")
	dslUUID    = uuid.MustParse("0193a1b2-0000-7000-8000-000000000001")
)

// dslRefs 是编译测试使用的引用：一个有产品状态行的 productKey、一个静态分组与一个动态分组。
func dslRefs(t testing.TB) *biz.DeviceFilter {
	t.Helper()
	dyn, err := biz.ParseGroupFilter(`tags.line = "a" OR state = STATE_SLEEPING`)
	require.NoError(t, err)
	return &biz.DeviceFilter{
		ProductIDs: map[string]uuid.UUID{"a1B2c3D4e5F": dslProduct},
		Groups: map[uuid.UUID]biz.FilterGroup{
			dslStatic: {}, dslDynamic: {Dynamic: true, Expr: dyn},
		},
	}
}

func compileSrc(t testing.TB, src string) sqlExpr {
	t.Helper()
	f, err := biz.ParseDeviceFilter(src)
	require.NoError(t, err, src)
	refs := dslRefs(t)
	refs.Expr = f
	out, err := compileFilter(refs)
	require.NoError(t, err, src)
	return out
}

// TestCompileFilterGolden 固定每个字段 × 运算符生成的 SQL 片段与参数（第 5.5.2 节，state 为 5 个取值 × = / != 共 10 条）。
func TestCompileFilterGolden(t *testing.T) {
	t.Parallel()
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	online := "(d.enabled AND d.activate_time IS NOT NULL AND EXISTS (SELECT 1 FROM device_connectivity c WHERE " +
		"c.tenant_id = d.tenant_id AND c.device_id = d.id AND c.state IN ('online')))"
	sleeping := "(d.enabled AND d.activate_time IS NOT NULL AND EXISTS (SELECT 1 FROM device_connectivity c WHERE " +
		"c.tenant_id = d.tenant_id AND c.device_id = d.id AND c.state IN ('sleeping')))"
	offline := "(d.enabled AND d.activate_time IS NOT NULL AND NOT EXISTS (SELECT 1 FROM device_connectivity c WHERE " +
		"c.tenant_id = d.tenant_id AND c.device_id = d.id AND c.state IN ('online', 'sleeping')))"
	inactive := "(d.enabled AND d.activate_time IS NULL)"
	disabled := "(NOT d.enabled)"
	static := "EXISTS (SELECT 1 FROM device_group_member m WHERE m.tenant_id = d.tenant_id AND m.group_id = ? AND " +
		"m.device_id = d.id)"
	tests := []struct {
		src  string
		sql  string
		args []any
	}{
		{`product_key="a1B2c3D4e5F"`, "d.product_id = ?", []any{dslProduct}},
		{`product_key!="a1B2c3D4e5F"`, "d.product_id <> ?", []any{dslProduct}},
		{`product_key="zzzzzzzz"`, "FALSE", nil},
		{`product_key!="zzzzzzzz"`, "TRUE", nil},
		{`device_name="dev-0001"`, "d.name = ?", []any{"dev-0001"}},
		{`device_name!="dev-0001"`, "d.name <> ?", []any{"dev-0001"}},
		{`device_name="a_b*"`, "(d.name ~>=~ ? AND d.name ~<~ ?)", []any{"a_b", "a_c"}},
		{`device_name="dev-z*"`, "(d.name ~>=~ ? AND d.name ~<~ ?)", []any{"dev-z", "dev-{"}},
		{`display_name="客厅"`, "d.display_name = ?", []any{"客厅"}},
		{`display_name="100%\\*"`, `d.display_name LIKE ? ESCAPE '\'`, []any{`100\%\\%`}},
		{`state=STATE_ONLINE`, online, nil},
		{`state!=STATE_ONLINE`, "NOT (" + online + ")", nil},
		{`state=STATE_SLEEPING`, sleeping, nil},
		{`state!=STATE_SLEEPING`, "NOT (" + sleeping + ")", nil},
		{`state=STATE_OFFLINE`, offline, nil},
		{`state!=STATE_OFFLINE`, "NOT (" + offline + ")", nil},
		{`state=STATE_INACTIVE`, inactive, nil},
		{`state!=STATE_INACTIVE`, "NOT (" + inactive + ")", nil},
		{`state=STATE_DISABLED`, disabled, nil},
		{`state!=STATE_DISABLED`, "NOT (" + disabled + ")", nil},
		{`tags.region="sh"`, "d.tags @> jsonb_build_object(?::text, ?::text)", []any{"region", "sh"}},
		{`tags.region!="sh"`, "NOT (d.tags @> jsonb_build_object(?::text, ?::text))", []any{"region", "sh"}},
		{`tags.region:*`, "d.tags ?? ?::text", []any{"region"}},
		{`group="deviceGroups/` + dslStatic.String() + `"`, static, []any{dslStatic}},
		{
			`group="deviceGroups/` + dslDynamic.String() + `"`,
			"((d.tags @> jsonb_build_object(?::text, ?::text) OR " + sleeping + "))",
			[]any{"line", "a"},
		},
		{`department="departments/` + dslUUID.String() + `"`, "(d.org_id IS NOT NULL AND d.org_id = ?)", []any{dslUUID}},
		{`department!="departments/` + dslUUID.String() + `"`, "d.org_id IS DISTINCT FROM ?", []any{dslUUID}},
		{`name="devices/` + dslUUID.String() + `"`, "d.id = ?", []any{dslUUID}},
		{`name!="devices/` + dslUUID.String() + `"`, "d.id <> ?", []any{dslUUID}},
		{`create_time<"2026-01-01T08:00:00+08:00"`, "d.created_at < ?", []any{ts}},
		{`create_time<="2026-01-01T00:00:00Z"`, "d.created_at <= ?", []any{ts}},
		{`create_time>"2026-01-01T00:00:00Z"`, "d.created_at > ?", []any{ts}},
		{`create_time>="2026-01-01T00:00:00Z"`, "d.created_at >= ?", []any{ts}},
		{`activate_time<"2026-01-01T00:00:00Z"`, "(d.activate_time IS NOT NULL AND d.activate_time < ?)", []any{ts}},
		{`activate_time<="2026-01-01T00:00:00Z"`, "(d.activate_time IS NOT NULL AND d.activate_time <= ?)", []any{ts}},
		{`activate_time>"2026-01-01T00:00:00Z"`, "(d.activate_time IS NOT NULL AND d.activate_time > ?)", []any{ts}},
		{`activate_time>="2026-01-01T00:00:00Z"`, "(d.activate_time IS NOT NULL AND d.activate_time >= ?)", []any{ts}},
		{
			`state=STATE_ONLINE AND (tags.a="1" OR NOT tags.b:*)`,
			"(" + online + " AND (d.tags @> jsonb_build_object(?::text, ?::text) OR NOT (d.tags ?? ?::text)))",
			[]any{"a", "1", "b"},
		},
	}
	for _, tt := range tests {
		got := compileSrc(t, tt.src)
		assert.Equal(t, tt.sql, got.SQL, tt.src)
		assert.Equal(t, tt.args, got.Args, tt.src)
	}
	none, err := compileFilter(nil)
	require.NoError(t, err)
	assert.Equal(t, sqlExpr{SQL: "TRUE"}, none)
}

func TestCompileFilterErrors(t *testing.T) {
	t.Parallel()
	f, err := biz.ParseDeviceFilter(`group="deviceGroups/` + dslStatic.String() + `"`)
	require.NoError(t, err)
	_, err = compileFilter(&biz.DeviceFilter{Expr: f})
	require.Error(t, err, "分组未解析是编程错误")
	_, err = compileFilter(&biz.DeviceFilter{Expr: f, Groups: map[uuid.UUID]biz.FilterGroup{
		dslStatic: {Dynamic: true},
	}})
	require.Error(t, err, "动态分组缺少条件")
}

func TestRebind(t *testing.T) {
	t.Parallel()
	got, n := rebind("a = ? AND d.tags ?? ?::text AND (b, c) < (?, ?)")
	assert.Equal(t, "a = $1 AND d.tags ? $2::text AND (b, c) < ($3, $4)", got)
	assert.Equal(t, 4, n)
}

func TestLikePrefix(t *testing.T) {
	t.Parallel()
	assert.Equal(t, `a\_b\%c\\d%`, likePrefix(`a_b%c\d`))
	assert.Equal(t, `设备%`, likePrefix(`设备`))
}

// filterFragments 是编译器可能输出的全部固定片段（fuzz 断言输出只由它们拼接）。
var filterFragments = func() []string {
	out := []string{
		sqlOpen, sqlClose, sqlAnd, sqlOr, sqlNot, sqlTrue, sqlFalse, sqlProductEq, sqlProductNe, sqlNameEq, sqlNameNe,
		sqlNamePrefix, sqlDisplayNameEq, sqlDisplayNameLike, sqlTagEq, sqlTagNe, sqlTagHas, sqlGroupStatic,
	}
	for _, f := range stateSQL {
		out = append(out, f)
	}
	for _, ops := range compareSQL {
		for _, f := range ops {
			out = append(out, f)
		}
	}
	// 长片段优先匹配，避免 "(" 抢先匹配 "(d.org_id …" 之类以括号开头的片段
	slices.SortFunc(out, func(a, b string) int { return len(b) - len(a) })
	return out
}()

// onlyFragments 判断 sql 能否完全由固定片段依次拼接而成。
func onlyFragments(sql string) bool {
	for sql != "" {
		matched := false
		for _, f := range filterFragments {
			if rest, ok := strings.CutPrefix(sql, f); ok {
				sql, matched = rest, true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// FuzzCompileFilter 断言任意通过解析的条件编译后只含白名单片段，占位符个数等于参数个数（第 5.5.5 节）。
func FuzzCompileFilter(f *testing.F) {
	for _, seed := range []string{
		`product_key="a1B2c3D4e5F" AND tags.region="sh" AND state=STATE_ONLINE`,
		`NOT (device_name="a*" OR display_name="x'; DROP TABLE device; --*")`,
		`tags.k:* OR tags.k!="?" AND department!="departments/` + dslUUID.String() + `"`,
		`group="deviceGroups/` + dslDynamic.String() + `" AND group="deviceGroups/` + dslStatic.String() + `"`,
		`create_time>="2026-01-01T00:00:00Z" AND activate_time<"2026-02-01T00:00:00.5+08:00"`,
		`name!="devices/` + dslUUID.String() + `" AND state!=STATE_OFFLINE`,
	} {
		f.Add(seed)
	}
	refs := dslRefs(f)
	f.Fuzz(func(t *testing.T, src string) {
		parsed, err := biz.ParseDeviceFilter(src)
		if err != nil || parsed == nil {
			return
		}
		groupsKnown := true
		dsl.Walk(parsed.Root, func(e dsl.Expr) bool {
			if c, ok := e.(*dsl.Compare); ok && c.Field == biz.FilterFieldGroup {
				id, _ := resourceID(c.Value.Text)
				_, known := refs.Groups[id]
				groupsKnown = groupsKnown && known
			}
			return true
		})
		if !groupsKnown {
			return // 未解析的分组由 ResolveDeviceFilter 以 group_not_found 拒绝，不会进入编译
		}
		filter := *refs
		filter.Expr = parsed
		out, err := compileFilter(&filter)
		if err != nil {
			t.Fatalf("编译失败 %q: %v", src, err)
		}
		if !onlyFragments(out.SQL) {
			t.Fatalf("SQL 含白名单之外的片段 %q: %s", src, out.SQL)
		}
		if _, n := rebind(out.SQL); n != len(out.Args) {
			t.Fatalf("占位符 %d 个、参数 %d 个: %q", n, len(out.Args), src)
		}
	})
}
