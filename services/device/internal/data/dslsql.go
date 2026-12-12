package data

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 本文件把设备检索 DSL 的 AST 编译为设备表（别名 d）上的 SQL 条件（设计第 5.5.2、5.5.3、5.5.5 节）：SQL 只由下面的固定片段
// 拼接，字段名与运算符来自白名单，所有取值（含 tags.<key> 的键）都是绑定参数；LIKE 的取值转义 %、_、\ 并声明 ESCAPE。
// 对四种节点做穷尽的类型分支；可空列补 IS NOT NULL 或用 IS DISTINCT FROM、EXISTS，使 NOT 不受 SQL 三值逻辑影响。
// 片段中的 ? 为绑定参数占位符，?? 为 jsonb 的存在运算符 ?（rebind 时分别替换为 $n 与 ?）。
//
// 设备表开启 FORCE RLS，应用账号的查询中只有 LEAKPROOF 的运算符能作为索引条件（安全屏障）：LIKE（textlike）不是 LEAKPROOF，
// device_name 的前缀因此编译为 text_pattern_ops 的范围比较 ~>=~ / ~<~（LEAKPROOF，走 idx_device_tenant_id_name）。

// 逻辑连接与常量片段。
const (
	sqlOpen  = "("
	sqlClose = ")"
	sqlAnd   = " AND "
	sqlOr    = " OR "
	sqlNot   = "NOT ("
	sqlTrue  = "TRUE"
	sqlFalse = "FALSE"
)

// 比较片段（每个字段 × 运算符一个，golden 测试固定）。
const (
	sqlProductEq       = "d.product_id = ?"
	sqlProductNe       = "d.product_id <> ?"
	sqlNameEq          = "d.name = ?"
	sqlNameNe          = "d.name <> ?"
	sqlNamePrefix      = "(d.name ~>=~ ? AND d.name ~<~ ?)"
	sqlDisplayNameEq   = "d.display_name = ?"
	sqlDisplayNameLike = `d.display_name LIKE ? ESCAPE '\'`
	sqlTagEq           = "d.tags @> jsonb_build_object(?::text, ?::text)"
	sqlTagNe           = "NOT (d.tags @> jsonb_build_object(?::text, ?::text))"
	sqlTagHas          = "d.tags ?? ?::text"
	sqlGroupStatic     = "EXISTS (SELECT 1 FROM device_group_member m WHERE m.tenant_id = d.tenant_id AND " +
		"m.group_id = ? AND m.device_id = d.id)"
	sqlDepartmentEq     = "(d.org_id IS NOT NULL AND d.org_id = ?)"
	sqlDepartmentNe     = "d.org_id IS DISTINCT FROM ?"
	sqlIDEq             = "d.id = ?"
	sqlIDNe             = "d.id <> ?"
	sqlCreatedLt        = "d.created_at < ?"
	sqlCreatedLe        = "d.created_at <= ?"
	sqlCreatedGt        = "d.created_at > ?"
	sqlCreatedGe        = "d.created_at >= ?"
	sqlActivatedLt      = "(d.activate_time IS NOT NULL AND d.activate_time < ?)"
	sqlActivatedLe      = "(d.activate_time IS NOT NULL AND d.activate_time <= ?)"
	sqlActivatedGt      = "(d.activate_time IS NOT NULL AND d.activate_time > ?)"
	sqlActivatedGe      = "(d.activate_time IS NOT NULL AND d.activate_time >= ?)"
	sqlConnSemiJoinHead = "EXISTS (SELECT 1 FROM device_connectivity c WHERE c.tenant_id = d.tenant_id AND " +
		"c.device_id = d.id AND c.state IN "
)

// stateSQL 是 state 各取值的条件（第 5.3 节的五行合成规则，两两互斥且覆盖全部；!= 编译为 NOT (该取值的条件)）。
// 连接状态以 EXISTS 半连接判定（没有连接状态行按 offline 计），不用左连接加 COALESCE（规划器无法化简与下推）。
var stateSQL = map[biz.State]string{
	biz.StateOnline:   "(d.enabled AND d.activate_time IS NOT NULL AND " + sqlConnSemiJoinHead + "('online')))",
	biz.StateSleeping: "(d.enabled AND d.activate_time IS NOT NULL AND " + sqlConnSemiJoinHead + "('sleeping')))",
	biz.StateOffline: "(d.enabled AND d.activate_time IS NOT NULL AND NOT " + sqlConnSemiJoinHead +
		"('online', 'sleeping')))",
	biz.StateInactive: "(d.enabled AND d.activate_time IS NULL)",
	biz.StateDisabled: "(NOT d.enabled)",
}

// compareSQL 是按「字段 × 运算符」查表的单参数片段（取值的转换见 compiler.compare）。
var compareSQL = map[string]map[dsl.Op]string{
	biz.FilterFieldDepartment: {dsl.OpEq: sqlDepartmentEq, dsl.OpNe: sqlDepartmentNe},
	biz.FilterFieldName:       {dsl.OpEq: sqlIDEq, dsl.OpNe: sqlIDNe},
	biz.FilterFieldCreateTime: {
		dsl.OpLt: sqlCreatedLt, dsl.OpLe: sqlCreatedLe, dsl.OpGt: sqlCreatedGt, dsl.OpGe: sqlCreatedGe,
	},
	biz.FilterFieldActivateTime: {
		dsl.OpLt: sqlActivatedLt, dsl.OpLe: sqlActivatedLe, dsl.OpGt: sqlActivatedGt, dsl.OpGe: sqlActivatedGe,
	},
}

// compileFilter 把已解析引用的条件编译为设备表（别名 d）上的条件；f 或其条件为 nil 时为 TRUE。租户、软删除与数据范围的
// 条件由查询方附加。
func compileFilter(f *biz.DeviceFilter) (sqlExpr, error) {
	if f == nil || f.Expr == nil {
		return sqlExpr{SQL: sqlTrue}, nil
	}
	c := &compiler{refs: f}
	if err := c.expr(f.Expr.Root); err != nil {
		return sqlExpr{}, err
	}
	return sqlExpr{SQL: c.sb.String(), Args: c.args}, nil
}

// compiler 是一次编译的状态。
type compiler struct {
	refs *biz.DeviceFilter
	sb   strings.Builder
	args []any
}

func (c *compiler) write(fragment string, args ...any) {
	c.sb.WriteString(fragment)
	c.args = append(c.args, args...)
}

// expr 对四种节点做穷尽的类型分支。
func (c *compiler) expr(e dsl.Expr) error {
	switch e := e.(type) {
	case *dsl.And:
		return c.binary(e.Left, sqlAnd, e.Right)
	case *dsl.Or:
		return c.binary(e.Left, sqlOr, e.Right)
	case *dsl.Not:
		c.write(sqlNot)
		if err := c.expr(e.X); err != nil {
			return err
		}
		c.write(sqlClose)
		return nil
	case *dsl.Compare:
		return c.compare(e)
	default:
		return fmt.Errorf("device: 未知的 DSL 节点 %T", e)
	}
}

func (c *compiler) binary(l dsl.Expr, op string, r dsl.Expr) error {
	c.write(sqlOpen)
	if err := c.expr(l); err != nil {
		return err
	}
	c.write(op)
	if err := c.expr(r); err != nil {
		return err
	}
	c.write(sqlClose)
	return nil
}

// compare 编译一个比较；字段、运算符与取值格式已由 Schema 校验，这里只按白名单查表。
func (c *compiler) compare(e *dsl.Compare) error {
	v := e.Value
	switch e.Field {
	case biz.FilterFieldProductKey:
		return c.productKey(e)
	case biz.FilterFieldDeviceName:
		return c.text(e, sqlNameEq, sqlNameNe, c.namePrefix)
	case biz.FilterFieldDisplayName:
		return c.text(e, sqlDisplayNameEq, "", c.displayNamePrefix)
	case biz.FilterFieldState:
		return c.state(e)
	case biz.FilterFieldTags:
		return c.tags(e)
	case biz.FilterFieldGroup:
		return c.group(e)
	case biz.FilterFieldDepartment, biz.FilterFieldName:
		id, err := resourceID(v.Text)
		if err != nil {
			return err
		}
		return c.lookup(e, id)
	case biz.FilterFieldCreateTime, biz.FilterFieldActivateTime:
		t, err := time.Parse(time.RFC3339Nano, v.Text)
		if err != nil {
			return fmt.Errorf("device: DSL 时间取值无法解析: %w", err)
		}
		return c.lookup(e, t.UTC())
	default:
		return unsupported(e)
	}
}

// tags 编译 tags.<key>：= 为包含（@>），!= 为不包含（没有该标签的设备也满足），:* 为键存在（?）；键与值都是绑定参数。
// @> 与 ? 不是 LEAKPROOF，FORCE RLS 下用不到 idx_device_tags，在 D-N-27 落地前是租户内过滤（设计第 5.5.2、8.6 节）。
func (c *compiler) tags(e *dsl.Compare) error {
	switch e.Op {
	case dsl.OpEq:
		c.write(sqlTagEq, e.Key, e.Value.Text)
	case dsl.OpNe:
		c.write(sqlTagNe, e.Key, e.Value.Text)
	case dsl.OpHas:
		c.write(sqlTagHas, e.Key)
	default:
		return unsupported(e)
	}
	return nil
}

// lookup 按「字段 × 运算符」查表写入单参数片段。
func (c *compiler) lookup(e *dsl.Compare, arg any) error {
	fragment, ok := compareSQL[e.Field][e.Op]
	if !ok {
		return unsupported(e)
	}
	c.write(fragment, arg)
	return nil
}

// productKey 编译 product_key：经产品状态行解析为产品 ID，复用产品内名称唯一索引；没有产品状态行时 = 为 FALSE、
// != 为 TRUE（该产品下没有设备）。
func (c *compiler) productKey(e *dsl.Compare) error {
	id, ok := c.refs.ProductIDs[e.Value.Text]
	switch {
	case e.Op == dsl.OpEq && ok:
		c.write(sqlProductEq, id)
	case e.Op == dsl.OpEq:
		c.write(sqlFalse)
	case e.Op == dsl.OpNe && ok:
		c.write(sqlProductNe, id)
	case e.Op == dsl.OpNe:
		c.write(sqlTrue)
	default:
		return unsupported(e)
	}
	return nil
}

// namePrefix 写入 device_name 的前缀条件：[p, p 末字节加 1) 的字节序范围（deviceName 的字符集为 ASCII，范围恰为以 p 开头的
// 名称；~>=~ / ~<~ 是 LEAKPROOF，RLS 下可走 idx_device_tenant_id_name）。
func (c *compiler) namePrefix(p string) {
	upper := []byte(p)
	upper[len(upper)-1]++
	c.write(sqlNamePrefix, p, string(upper))
}

// displayNamePrefix 写入 display_name 的前缀条件（LIKE … ESCAPE，昵称没有索引，租户内过滤）。
func (c *compiler) displayNamePrefix(p string) { c.write(sqlDisplayNameLike, likePrefix(p)) }

// text 编译文本字段：= 精确匹配或前缀（prefix），!= 精确不等（ne 为空表示不支持）。
func (c *compiler) text(e *dsl.Compare, eq, ne string, prefix func(string)) error {
	switch {
	case e.Op == dsl.OpEq && e.Value.Prefix && e.Value.Text != "":
		prefix(e.Value.Text)
	case e.Op == dsl.OpEq && !e.Value.Prefix:
		c.write(eq, e.Value.Text)
	case e.Op == dsl.OpNe && ne != "" && !e.Value.Prefix:
		c.write(ne, e.Value.Text)
	default:
		return unsupported(e)
	}
	return nil
}

// state 编译 state：= 为该取值的条件，!= 为其取反（各条件都不为空，取反恰为其余四种状态）。
func (c *compiler) state(e *dsl.Compare) error {
	s, ok := biz.ParseState(e.Value.Text)
	fragment, known := stateSQL[s]
	if !ok || !known {
		return unsupported(e)
	}
	switch e.Op {
	case dsl.OpEq:
		c.write(fragment)
	case dsl.OpNe:
		c.write(sqlNot + fragment + sqlClose)
	default:
		return unsupported(e)
	}
	return nil
}

// group 编译 group：静态分组为成员表的 EXISTS 子查询，动态分组内联其条件（括号包围）。
func (c *compiler) group(e *dsl.Compare) error {
	id, err := resourceID(e.Value.Text)
	if err != nil {
		return err
	}
	g, ok := c.refs.Groups[id]
	switch {
	case !ok || e.Op != dsl.OpEq:
		return fmt.Errorf("device: DSL 引用的分组 %s 未解析", id)
	case !g.Dynamic:
		c.write(sqlGroupStatic, id)
		return nil
	case g.Expr == nil:
		return fmt.Errorf("device: 动态分组 %s 缺少条件", id)
	}
	c.write(sqlOpen)
	if err := c.expr(g.Expr.Root); err != nil {
		return err
	}
	c.write(sqlClose)
	return nil
}

func unsupported(e *dsl.Compare) error {
	return fmt.Errorf("device: DSL 字段 %s 不支持运算符 %s", e.Field, e.Op)
}

// resourceID 返回资源名 {集合}/{uuid} 中的 ID（格式已由 Schema 校验）。
func resourceID(name string) (uuid.UUID, error) {
	_, raw, ok := strings.Cut(name, "/")
	id, err := uuid.Parse(raw)
	if !ok || err != nil {
		return uuid.Nil, fmt.Errorf("device: DSL 资源名取值非法: %w", err)
	}
	return id, nil
}

// likePrefix 返回前缀匹配的 LIKE 模式：转义 \、%、_ 后加 %（ESCAPE '\'）。
func likePrefix(prefix string) string {
	var b strings.Builder
	for _, r := range prefix {
		if r == '\\' || r == '%' || r == '_' {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	b.WriteByte('%')
	return b.String()
}

// rebind 把片段的占位符改写为 PostgreSQL 的位置参数：? 依次替换为 $1、$2 …，?? 替换为 jsonb 运算符 ?。SQL 只含固定片段，
// 不含任何取值，因此按字符改写是安全的。返回改写后的 SQL 与占位符个数。
func rebind(sql string) (string, int) {
	var b strings.Builder
	n := 0
	for i := 0; i < len(sql); i++ {
		if sql[i] != '?' {
			b.WriteByte(sql[i])
			continue
		}
		if i+1 < len(sql) && sql[i+1] == '?' {
			b.WriteByte('?')
			i++
			continue
		}
		n++
		b.WriteString("$" + strconv.Itoa(n))
	}
	return b.String(), n
}

// FilterRefRepo 实现 biz.FilterRefRepo：在所绑定连接池的事务内读取 DSL 引用的产品状态行与分组。
type FilterRefRepo struct{ d *Data }

var _ biz.FilterRefRepo = (*FilterRefRepo)(nil)

// NewFilterRefRepo 创建引用解析仓储；d 须与调用方所用 Transactor 绑定同一个连接池（北向列表为查询池）。
func NewFilterRefRepo(d *Data) *FilterRefRepo { return &FilterRefRepo{d: d} }

// ProductIDs 实现 biz.FilterRefRepo（uk_device_product_state_tenant_id_product_key，墓碑产品照常查到）。
func (r *FilterRefRepo) ProductIDs(ctx context.Context, tenantID uuid.UUID, productKeys []string,
) (map[string]uuid.UUID, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		ProductKey string
		ProductID  uuid.UUID
	}
	err = tx.Raw(`SELECT product_key, product_id FROM device_product_state
WHERE tenant_id = ? AND product_key = ANY(?)`, tenantID, db.Array(productKeys)).Scan(&rows).Error
	if err != nil {
		return nil, wrap("解析 product_key", err)
	}
	out := make(map[string]uuid.UUID, len(rows))
	for _, row := range rows {
		out[row.ProductKey] = row.ProductID
	}
	return out, nil
}

// Groups 实现 biz.FilterRefRepo。
func (r *FilterRefRepo) Groups(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID,
) (map[uuid.UUID]biz.StoredGroup, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		ID     uuid.UUID
		Type   string
		Filter *string
	}
	err = tx.Raw(`SELECT id, type, filter FROM device_group WHERE tenant_id = ? AND id = ANY(?) AND deleted_at IS NULL`,
		tenantID, db.Array(ids)).Scan(&rows).Error
	if err != nil {
		return nil, wrap("读取 DSL 引用的分组", err)
	}
	out := make(map[uuid.UUID]biz.StoredGroup, len(rows))
	for _, row := range rows {
		g := biz.StoredGroup{Dynamic: row.Type == groupTypeDynamic}
		if row.Filter != nil {
			g.Filter = *row.Filter
		}
		out[row.ID] = g
	}
	return out, nil
}

// groupTypeDynamic 是 device_group.type 中动态分组的取值。
const groupTypeDynamic = "dynamic"
