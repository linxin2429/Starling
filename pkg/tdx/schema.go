package tdx

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// 本文件实现 schema 管理器使用的 DDL 操作。按 TD-26，只有 data 服务的 schema 管理器调用这些方法；
// 全部操作幂等（TD-29），并计入 iot_tdx_schema_ddl_total（TD-31）。DDL 审计由调用方写 AUDIT 流。

// 库的缓存模型（CACHEMODEL）。
const (
	CacheModelNone      = "none"
	CacheModelLastRow   = "last_row"
	CacheModelLastValue = "last_value"
	CacheModelBoth      = "both"
)

// DatabaseOptions 是建库参数（TD-06、TD-07、TD-08）。零值字段使用 TDengine 默认值。
type DatabaseOptions struct {
	// Name 是库名。
	Name string
	// KeepDays 是保留天数，必须不小于 DurationDays 的 3 倍。
	KeepDays int
	// DurationDays 是单个数据文件覆盖的天数。
	DurationDays int
	// Replica 是副本数（生产 3，开发 1）。
	Replica int
	// Precision 是时间精度，平台固定为 ms；为空时取 ms。
	Precision string
	// CacheModel 是最新值缓存模型，设备数据库为 both。
	CacheModel string
	// VGroups 是 vgroup 数，0 表示默认。
	VGroups int
	// CacheSizeMB 是每个 vnode 的最新值缓存大小（MB），0 表示默认。
	CacheSizeMB int
	// WALLevel 是 WAL 级别（1 或 2），0 表示默认。
	WALLevel int
}

// DatabaseInfo 是库的当前参数（取自 information_schema.ins_databases）。
type DatabaseInfo struct {
	Name       string
	Keep       string
	Duration   string
	CacheModel string
	Replica    int
	Precision  string
	VGroups    int
	WALLevel   int
	CacheSize  int
}

// validate 校验建库参数。
func (o *DatabaseOptions) validate() error {
	if err := ValidateIdent(o.Name); err != nil {
		return err
	}
	if o.Precision == "" {
		o.Precision = "ms"
	}
	if !oneOf(o.Precision, "ms", "us", "ns") {
		return ErrInvalidSchema.WithMessage("精度只能是 ms、us、ns")
	}
	if !oneOf(o.CacheModel, "", CacheModelNone, CacheModelLastRow, CacheModelLastValue, CacheModelBoth) {
		return ErrInvalidSchema.WithMessage("非法的 CACHEMODEL")
	}
	if min(o.KeepDays, o.DurationDays, o.Replica, o.VGroups, o.CacheSizeMB, o.WALLevel) < 0 {
		return ErrInvalidSchema.WithMessage("库参数不能为负")
	}
	if o.KeepDays > 0 && o.DurationDays > 0 && o.KeepDays < 3*o.DurationDays {
		// 实测 3.4.3.9：违反时返回 0x2619「keep2 >= keep1 >= keep0 >= 3 * duration」。
		return ErrInvalidSchema.WithMessage("KEEP 必须不小于 DURATION 的 3 倍")
	}
	if o.Replica != 0 && o.Replica != 1 && o.Replica != 3 {
		return ErrInvalidSchema.WithMessage("REPLICA 只能是 1 或 3")
	}
	if o.WALLevel > 2 {
		return ErrInvalidSchema.WithMessage("WAL_LEVEL 只能是 1 或 2")
	}
	return nil
}

func oneOf(s string, options ...string) bool {
	for _, o := range options {
		if s == o {
			return true
		}
	}
	return false
}

// createDatabaseSQL 生成建库语句。
func (o *DatabaseOptions) createDatabaseSQL() string {
	var sb strings.Builder
	sb.WriteString("CREATE DATABASE IF NOT EXISTS ")
	sb.WriteString(quoteIdent(o.Name))
	if o.KeepDays > 0 {
		sb.WriteString(" KEEP " + strconv.Itoa(o.KeepDays) + "d")
	}
	if o.DurationDays > 0 {
		sb.WriteString(" DURATION " + strconv.Itoa(o.DurationDays) + "d")
	}
	if o.Replica > 0 {
		sb.WriteString(" REPLICA " + strconv.Itoa(o.Replica))
	}
	sb.WriteString(" PRECISION " + quoteString(o.Precision))
	if o.CacheModel != "" {
		sb.WriteString(" CACHEMODEL " + quoteString(o.CacheModel))
	}
	if o.VGroups > 0 {
		sb.WriteString(" VGROUPS " + strconv.Itoa(o.VGroups))
	}
	if o.CacheSizeMB > 0 {
		sb.WriteString(" CACHESIZE " + strconv.Itoa(o.CacheSizeMB))
	}
	if o.WALLevel > 0 {
		sb.WriteString(" WAL_LEVEL " + strconv.Itoa(o.WALLevel))
	}
	return sb.String()
}

// EnsureDatabase 幂等建库。库已存在时不修改参数（参数调整由 iotctl 的版本化脚本负责，TD-09），
// 但校验时间精度一致，不一致返回 ErrDatabaseMismatch。
func (c *Client) EnsureDatabase(ctx context.Context, opts DatabaseOptions) (DatabaseInfo, error) {
	if err := opts.validate(); err != nil {
		return DatabaseInfo{}, err
	}
	if err := c.ddl(ctx, "create", opts.createDatabaseSQL()); err != nil {
		return DatabaseInfo{}, err
	}
	info, err := c.DescribeDatabase(ctx, opts.Name)
	if err != nil {
		return DatabaseInfo{}, err
	}
	if info.Precision != opts.Precision {
		return info, ErrDatabaseMismatch.WithMessagef("库 %s 的精度为 %s，期望 %s", opts.Name, info.Precision, opts.Precision).
			WithMetadata("db", opts.Name)
	}
	return info, nil
}

// DescribeDatabase 返回库的当前参数；库不存在时返回 ErrSchemaMismatch。
func (c *Client) DescribeDatabase(ctx context.Context, name string) (DatabaseInfo, error) {
	if err := ValidateIdent(name); err != nil {
		return DatabaseInfo{}, err
	}
	q := "SELECT `name`, `keep`, `duration`, `cachemodel`, `replica`, `precision`, `vgroups`, `wal_level`," +
		" `cachesize` FROM information_schema.ins_databases WHERE `name` = " + quoteString(name)
	var info DatabaseInfo
	found := false
	err := c.queryRows(ctx, QueryMeta, q, func(rows *sql.Rows) error {
		for rows.Next() {
			found = true
			if err := rows.Scan(&info.Name, &info.Keep, &info.Duration, &info.CacheModel, &info.Replica,
				&info.Precision, &info.VGroups, &info.WALLevel, &info.CacheSize); err != nil {
				return err
			}
		}
		return rows.Err()
	})
	if err != nil {
		return DatabaseInfo{}, err
	}
	if !found {
		return DatabaseInfo{}, ErrSchemaMismatch.WithMessagef("库 %s 不存在", name).WithMetadata("db", name)
	}
	return info, nil
}

// SuperTable 是超级表定义。
type SuperTable struct {
	// DB 是库名。
	DB string
	// Name 是超级表名。
	Name string
	// Columns 是列，第一列必须为 ts TIMESTAMP；第二列可声明为复合主键（TD-24）。
	Columns []Column
	// Tags 是标签，至少一个（TD-21）。
	Tags []Column
}

// validate 校验超级表定义：标识符、列与标签不重名、ts 列、复合主键位置与类型、行长预算。
func (st *SuperTable) validate() error {
	if err := ValidateIdent(st.DB); err != nil {
		return err
	}
	if err := ValidateIdent(st.Name); err != nil {
		return err
	}
	if len(st.Columns) < 2 {
		return ErrInvalidSchema.WithMessage("超级表至少需要 ts 和一个数据列")
	}
	if len(st.Tags) == 0 {
		return ErrInvalidSchema.WithMessage("超级表至少需要一个标签")
	}
	if st.Columns[0].Name != TSColumn || st.Columns[0].Type != TypeTimestamp || st.Columns[0].PrimaryKey {
		return ErrInvalidSchema.WithMessage("第一列必须是 ts TIMESTAMP")
	}
	seen := make(map[string]bool, len(st.Columns)+len(st.Tags))
	for i, col := range st.Columns {
		if err := validateColumn(col, seen); err != nil {
			return err
		}
		if err := validatePrimaryKey(i, col); err != nil {
			return err
		}
	}
	for _, tag := range st.Tags {
		if tag.PrimaryKey {
			return ErrInvalidSchema.WithMessage("标签不能声明为主键").WithMetadata("tag", tag.Name)
		}
		if err := validateColumn(tag, seen); err != nil {
			return err
		}
	}
	return CheckBudget(st.Columns, st.Tags)
}

// validatePrimaryKey 校验复合主键：只能是第二列，类型为 INT、BIGINT 或 VARCHAR（TD-24）。
func validatePrimaryKey(i int, col Column) error {
	if !col.PrimaryKey {
		return nil
	}
	if i != 1 {
		return ErrInvalidSchema.WithMessage("复合主键只能是第二列").WithMetadata("column", col.Name)
	}
	switch col.Type.Kind {
	case KindInt, KindBigInt, KindVarchar:
		return nil
	default:
		return ErrInvalidSchema.WithMessage("复合主键只能是 INT、BIGINT 或 VARCHAR").WithMetadata("column", col.Name)
	}
}

func validateColumn(col Column, seen map[string]bool) error {
	if err := ValidateIdent(col.Name); err != nil {
		return err
	}
	if seen[col.Name] {
		return ErrInvalidSchema.WithMessage("列名或标签名重复").WithMetadata("column", col.Name)
	}
	seen[col.Name] = true
	if err := col.Type.Validate(); err != nil {
		return fmt.Errorf("列 %s: %w", col.Name, err)
	}
	return nil
}

// createSQL 生成建超级表语句。
func (st *SuperTable) createSQL() string {
	var sb strings.Builder
	sb.WriteString("CREATE STABLE IF NOT EXISTS ")
	sb.WriteString(qualified(st.DB, st.Name))
	sb.WriteString(" (")
	for i, col := range st.Columns {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(quoteIdent(col.Name) + " " + col.Type.SQL())
		if col.PrimaryKey {
			sb.WriteString(" PRIMARY KEY")
		}
	}
	sb.WriteString(") TAGS (")
	for i, tag := range st.Tags {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(quoteIdent(tag.Name) + " " + tag.Type.SQL())
	}
	sb.WriteByte(')')
	return sb.String()
}

// EnsureSuperTable 幂等建超级表；已存在时按 AddColumns 的规则补齐缺失列、加宽 VARCHAR。
// 标签或复合主键与现有结构不一致时返回 ErrSchemaConflict。返回本次新增或加宽的列名。
func (c *Client) EnsureSuperTable(ctx context.Context, st SuperTable) ([]string, error) {
	if err := st.validate(); err != nil {
		return nil, err
	}
	cols, tags, err := c.DescribeSuperTable(ctx, st.DB, st.Name)
	switch {
	case err == nil:
	case isNotFound(err):
		return nil, c.ddl(ctx, "create", st.createSQL())
	default:
		return nil, err
	}
	if err := compareFixed(st, cols, tags); err != nil {
		return nil, err
	}
	return c.alterColumns(ctx, st.DB, st.Name, cols, tags, st.Columns[1:])
}

// compareFixed 校验不可变部分：标签集合与类型、复合主键。
func compareFixed(st SuperTable, cols, tags []Column) error {
	if len(tags) != len(st.Tags) {
		return conflict(st.Name, "标签数量与现有结构不一致")
	}
	for i, tag := range st.Tags {
		if tags[i].Name != tag.Name || tags[i].Type != tag.Type {
			return conflict(st.Name, "标签 "+tag.Name+" 与现有结构不一致")
		}
	}
	wantPK := st.Columns[1].PrimaryKey
	havePK := len(cols) > 1 && cols[1].PrimaryKey
	if wantPK != havePK || (wantPK && (cols[1].Name != st.Columns[1].Name || cols[1].Type != st.Columns[1].Type)) {
		return conflict(st.Name, "复合主键与现有结构不一致")
	}
	return nil
}

func conflict(stable, msg string) error {
	return ErrSchemaConflict.WithMessage(msg).WithMetadata("stable", stable)
}

// AddColumns 先 DESCRIBE 再比对，给超级表补齐缺失的列（TD-29、TD-30）：
// 已存在且类型相同（或现有 VARCHAR 更宽）的列跳过；VARCHAR / VARBINARY 只加宽（MODIFY COLUMN），不会变窄；
// 其他类型不一致返回 ErrSchemaConflict。
// 变更前用合并后的结构重新校验行长预算。返回实际新增或加宽的列名。
func (c *Client) AddColumns(ctx context.Context, db, stable string, want []Column) ([]string, error) {
	if err := ValidateIdent(db); err != nil {
		return nil, err
	}
	if err := ValidateIdent(stable); err != nil {
		return nil, err
	}
	for _, col := range want {
		if col.PrimaryKey {
			return nil, ErrInvalidSchema.WithMessage("不能新增复合主键列").WithMetadata("column", col.Name)
		}
		if err := validateColumn(col, map[string]bool{}); err != nil {
			return nil, err
		}
	}
	cols, tags, err := c.DescribeSuperTable(ctx, db, stable)
	if err != nil {
		return nil, err
	}
	return c.alterColumns(ctx, db, stable, cols, tags, want)
}

// columnChange 是一次列变更。
type columnChange struct {
	op  string // add_column 或 modify_column
	col Column
}

// diffColumns 计算把 want 合入现有结构所需的变更，返回变更与合并后的列。
func diffColumns(stable string, cols, tags, want []Column) ([]columnChange, []Column, error) {
	idx := make(map[string]int, len(cols)+len(tags))
	for i, col := range cols {
		idx[col.Name] = i
	}
	for _, tag := range tags {
		idx[tag.Name] = -1
	}
	merged := append([]Column(nil), cols...)
	var changes []columnChange
	for _, w := range want {
		i, ok := idx[w.Name]
		switch {
		case !ok:
			changes = append(changes, columnChange{op: "add_column", col: w})
			merged = append(merged, w)
			idx[w.Name] = len(merged) - 1
		case i < 0:
			return nil, nil, conflict(stable, "列 "+w.Name+" 与标签重名")
		case merged[i].Type == w.Type:
		case merged[i].Type.Kind == w.Type.Kind && w.Type.IsVar() && w.Type.Length < merged[i].Type.Length:
			// 现有列已更宽，期望的定义已被满足（例如按旧版本物模型重放 DDL），不做变更。
		case merged[i].Type.Kind == w.Type.Kind && w.Type.IsVar() && w.Type.Length > merged[i].Type.Length:
			changes = append(changes, columnChange{op: "modify_column", col: w})
			merged[i] = Column{Name: w.Name, Type: w.Type, PrimaryKey: merged[i].PrimaryKey}
		default:
			return nil, nil, conflict(stable, "列 "+w.Name+" 的类型与现有结构不一致（只允许加列与加宽 VARCHAR）")
		}
	}
	return changes, merged, nil
}

// alterColumns 计算差异、校验预算并执行 ADD / MODIFY COLUMN。
func (c *Client) alterColumns(ctx context.Context, db, stable string, cols, tags, want []Column) ([]string, error) {
	changes, merged, err := diffColumns(stable, cols, tags, want)
	if err != nil || len(changes) == 0 {
		return nil, err
	}
	if err := CheckBudget(merged, tags); err != nil {
		return nil, err
	}
	done := make([]string, 0, len(changes))
	for _, ch := range changes {
		verb := " ADD COLUMN "
		if ch.op == "modify_column" {
			verb = " MODIFY COLUMN "
		}
		stmt := "ALTER STABLE " + qualified(db, stable) + verb + quoteIdent(ch.col.Name) + " " + ch.col.Type.SQL()
		err := c.ddl(ctx, ch.op, stmt)
		if code, ok := ServerCode(err); ok && code == codeColumnExists {
			// 并发的 schema 管理器已加上同名列：视为成功（TD-29）。
			continue
		}
		if err != nil {
			return done, err
		}
		done = append(done, ch.col.Name)
	}
	return done, nil
}

// DescribeSuperTable 返回超级表的列与标签（DESCRIBE）；超级表不存在时返回 ErrSchemaMismatch。
func (c *Client) DescribeSuperTable(ctx context.Context, db, stable string) (cols, tags []Column, err error) {
	if err := ValidateIdent(stable); err != nil {
		return nil, nil, err
	}
	rawCols, rawTags, err := c.DescribeSuperTableRaw(ctx, db, stable)
	if err != nil {
		return nil, nil, err
	}
	cols, err = parseColumns(rawCols)
	if err != nil {
		return nil, nil, err
	}
	tags, err = parseColumns(rawTags)
	if err != nil {
		return nil, nil, err
	}
	return cols, tags, nil
}

// RawColumn 保留 DESCRIBE 的原始类型与长度，供结构核对识别平台不允许创建的列与标签。
type RawColumn struct {
	Name       string
	Type       string
	Length     int
	PrimaryKey bool
}

func parseColumns(fields []RawColumn) ([]Column, error) {
	cols := make([]Column, 0, len(fields))
	for _, f := range fields {
		ct, err := ParseColumnType(f.Type, f.Length)
		if err != nil {
			return nil, err
		}
		cols = append(cols, Column{Name: f.Name, Type: ct, PrimaryKey: f.PrimaryKey})
	}
	return cols, nil
}

// DescribeSuperTableRaw 读取 SuperTables 列出的原始结构（ADR-0046），不用于建表或生成 DDL。
// 非平台命名的表仍需检查。库名按平台规则校验，表名按 TDengine 的反引号规则转义。
func (c *Client) DescribeSuperTableRaw(ctx context.Context, db, stable string) (cols, tags []RawColumn, err error) {
	if err := ValidateIdent(db); err != nil {
		return nil, nil, err
	}
	if stable == "" || len(stable) > MaxTableNameLen || strings.ContainsRune(stable, 0) {
		return nil, nil, ErrInvalidIdentifier
	}
	stmt := "DESCRIBE " + qualified(db, strings.ReplaceAll(stable, "`", "``"))
	err = c.queryRows(ctx, QueryMeta, stmt, func(rows *sql.Rows) error {
		names, err := rows.Columns()
		if err != nil {
			return err
		}
		// DESCRIBE 输出 field、type、length、note 以及若干压缩相关列；只取前四列。
		if len(names) < 4 {
			return ErrInvalidSchema.WithMessage("DESCRIBE 返回的字段不足")
		}
		var col RawColumn
		var note string
		dest := make([]any, len(names))
		dest[0], dest[1], dest[2], dest[3] = &col.Name, &col.Type, &col.Length, &note
		for i := 4; i < len(dest); i++ {
			dest[i] = new(sql.RawBytes)
		}
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				return err
			}
			note = strings.TrimSpace(note)
			col.PrimaryKey = note == "COMPOSITE KEY" || note == "PRIMARY KEY"
			if note == "TAG" {
				tags = append(tags, col)
			} else {
				cols = append(cols, col)
			}
		}
		return rows.Err()
	})
	if err != nil {
		return nil, nil, err
	}
	return cols, tags, nil
}

// DropTables 删除子表（TD-32：只由删除 saga 或 iotctl 调用），不存在的表忽略。每条语句最多删除 100 张表。
func (c *Client) DropTables(ctx context.Context, db string, tables []string) error {
	if err := ValidateIdent(db); err != nil {
		return err
	}
	for _, t := range tables {
		if err := ValidateTableName(t); err != nil {
			return err
		}
	}
	const chunk = 100
	for start := 0; start < len(tables); start += chunk {
		end := min(start+chunk, len(tables))
		var sb strings.Builder
		sb.WriteString("DROP TABLE")
		for i, t := range tables[start:end] {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(" IF EXISTS " + qualified(db, t))
		}
		if err := c.ddl(ctx, "drop", sb.String()); err != nil {
			return err
		}
	}
	return nil
}

// ddl 执行一条 DDL 并记录指标与 span。
func (c *Client) ddl(ctx context.Context, op, stmt string) error {
	// leader 失去租约后停止提交后续 DDL。已发给驱动的语句仍可能生效，后继 leader 需幂等核对。
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, span := c.tracer.Start(ctx, "tdx.DDL", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system.name", "tdengine"), attribute.String("tdx.ddl_op", op)))
	defer span.End()
	_, err := c.db.ExecContext(ctx, stmt)
	c.metrics.schemaDDL.WithLabelValues(op, ddlResult(err)).Inc()
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "ddl failed")
		return fmt.Errorf("tdx: 执行 DDL（%s）: %w", op, toDomain(err, classify(err)))
	}
	return nil
}

// isNotFound 判断 DESCRIBE 等操作是否因对象不存在而失败。
func isNotFound(err error) bool {
	code, ok := ServerCode(err)
	return ok && (code == codeTableNotExist || code == codeStableNotExist)
}
