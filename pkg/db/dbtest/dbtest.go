// Package dbtest 提供 data 层单元测试使用的脚本化 SQL 假驱动（database/sql/driver 实现）：
// 按正则匹配语句返回预设的行、影响行数或错误，并记录全部语句与事务边界。
//
// 假驱动不解析 SQL，只验证调用方「发出了什么语句、带什么参数、在哪个事务中」；SQL 本身的正确性
// 由集成测试保证（TEST-20、ADR-0029）。典型用法：
//
//	fake := dbtest.New()
//	fake.On(`^SELECT .* FROM "tenant"`).Return([]string{"id", "code"}, []driver.Value{id.String(), "acme"})
//	fake.On(`^UPDATE "role"`).Fail(errors.New("boom"))
//	d, err := db.FromSQLDB(fake.Open(), db.Config{}) // 或 gorm.Open(postgres.New(postgres.Config{Conn: fake.Open()}))
//	…
//	calls := fake.Calls()
package dbtest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sync"
)

// Call 是一次语句调用。
type Call struct {
	// SQL 为驱动收到的语句（GORM 已把 ? 替换为 $n）。
	SQL string
	// Args 为参数值（未经 database/sql 转换，与调用方传入的值一致）。
	Args []any
	// Tx 为所属事务的序号（从 1 开始，与 Txs 的下标加 1 对应），0 表示不在事务中。
	Tx int
}

// Tx 是一个事务的记录。
type Tx struct {
	// Isolation 为请求的隔离级别（sql.LevelDefault 表示未指定）。
	Isolation sql.IsolationLevel
	// ReadOnly 为是否只读事务。
	ReadOnly bool
	// Committed 表示已提交（提交失败也记为 true）。
	Committed bool
	// RolledBack 表示已回滚。
	RolledBack bool
}

// Rule 是一条语句匹配规则，由 Driver.On 创建。
type Rule struct {
	re       *regexp.Regexp
	columns  []string
	rows     [][]driver.Value
	affected int64
	err      error
	rowsErr  error
	limit    int // 最多匹配次数，0 表示不限
	used     int
}

// Return 让匹配的查询返回 columns 与 rows（每行的值个数须与列数一致）。
func (r *Rule) Return(columns []string, rows ...[]driver.Value) *Rule {
	r.columns, r.rows = columns, rows
	return r
}

// Affect 让匹配的语句返回影响行数 n（Exec）。
func (r *Rule) Affect(n int64) *Rule {
	r.affected = n
	return r
}

// Fail 让匹配的语句返回 err。
func (r *Rule) Fail(err error) *Rule {
	r.err = err
	return r
}

// RowsErr 让匹配的查询在返回全部预设行之后以 err 结束遍历（模拟 rows.Err()）。
func (r *Rule) RowsErr(err error) *Rule {
	r.rowsErr = err
	return r
}

// Times 限制规则最多匹配 n 次，之后由后续规则（或默认结果）处理；n ≤ 0 表示不限。
func (r *Rule) Times(n int) *Rule {
	r.limit = max(n, 0)
	return r
}

// Driver 是脚本化的假驱动，并发安全。未匹配任何规则的语句：Exec 影响 0 行，Query 返回空结果集。
type Driver struct {
	mu           sync.Mutex
	rules        []*Rule
	calls        []Call
	txs          []Tx
	beginErrs    []error
	commitErrs   []error
	rollbackErrs []error
	pingErr      error
}

// New 创建假驱动。
func New() *Driver { return &Driver{} }

// Open 返回使用本驱动的 *sql.DB（每次调用都返回新的 *sql.DB，共享规则与记录）。
func (d *Driver) Open() *sql.DB { return sql.OpenDB(connector{d: d}) }

// On 登记一条规则：pattern 为匹配 SQL 的正则（非法时 panic，属于测试代码错误）。规则按登记顺序匹配。
func (d *Driver) On(pattern string) *Rule {
	r := &Rule{re: regexp.MustCompile(pattern)}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rules = append(d.rules, r)
	return r
}

// FailBegin 让之后的开启事务依次返回 errs（nil 元素表示该次成功），用完后恢复正常。
func (d *Driver) FailBegin(errs ...error) { d.queue(&d.beginErrs, errs) }

// FailCommit 让之后的提交依次返回 errs（nil 元素表示该次成功），用完后恢复正常。
func (d *Driver) FailCommit(errs ...error) { d.queue(&d.commitErrs, errs) }

// FailRollback 让之后的回滚依次返回 errs（nil 元素表示该次成功），用完后恢复正常。
func (d *Driver) FailRollback(errs ...error) { d.queue(&d.rollbackErrs, errs) }

// FailPing 让之后的 Ping 都返回 err（nil 表示恢复正常）。
func (d *Driver) FailPing(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pingErr = err
}

func (d *Driver) queue(dst *[]error, errs []error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	*dst = append(*dst, errs...)
}

// next 取出队列中的下一个错误（调用方持有锁）。
func next(q *[]error) error {
	if len(*q) == 0 {
		return nil
	}
	err := (*q)[0]
	*q = (*q)[1:]
	return err
}

// Calls 返回全部语句调用的副本。
func (d *Driver) Calls() []Call {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]Call(nil), d.calls...)
}

// SQL 返回全部语句的 SQL 文本（便于断言顺序）。
func (d *Driver) SQL() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, len(d.calls))
	for i, c := range d.calls {
		out[i] = c.SQL
	}
	return out
}

// Txs 返回全部事务记录的副本。
func (d *Driver) Txs() []Tx {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]Tx(nil), d.txs...)
}

// Reset 清空调用与事务记录（规则保留）。
func (d *Driver) Reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls, d.txs = nil, nil
}

// match 记录调用并返回首个可用的匹配规则（没有时为 nil）。c.tx 可能被 database/sql 在 ctx 取消时
// 从其他 goroutine 回滚而修改，因此在锁内读取。
func (d *Driver) match(c *conn, query string, args []driver.NamedValue) *Rule {
	vals := make([]any, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, Call{SQL: query, Args: vals, Tx: c.tx})
	for _, r := range d.rules {
		if r.limit > 0 && r.used >= r.limit {
			continue
		}
		if r.re.MatchString(query) {
			r.used++
			return r
		}
	}
	return nil
}

// connector 实现 driver.Connector。
type connector struct{ d *Driver }

func (c connector) Connect(context.Context) (driver.Conn, error) { return &conn{d: c.d}, nil }

func (c connector) Driver() driver.Driver { return drv(c) }

// drv 实现 driver.Driver（database/sql 只在 Connector.Driver 中使用）。
type drv struct{ d *Driver }

func (v drv) Open(string) (driver.Conn, error) { return &conn{d: v.d}, nil }

// conn 是一条假连接；tx 为当前事务序号（0 表示不在事务中），由 Driver.mu 保护。
type conn struct {
	d  *Driver
	tx int
}

var (
	_ driver.Conn               = (*conn)(nil)
	_ driver.ConnBeginTx        = (*conn)(nil)
	_ driver.ExecerContext      = (*conn)(nil)
	_ driver.QueryerContext     = (*conn)(nil)
	_ driver.NamedValueChecker  = (*conn)(nil)
	_ driver.Pinger             = (*conn)(nil)
	_ driver.ConnPrepareContext = (*conn)(nil)
)

// errUnsupported 表示调用了假驱动不支持的接口。
var errUnsupported = errors.New("dbtest: 不支持的操作")

func (c *conn) Prepare(string) (driver.Stmt, error) { return nil, errUnsupported }

func (c *conn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return nil, errUnsupported
}

func (c *conn) Close() error { return nil }

func (c *conn) Begin() (driver.Tx, error) { return nil, errUnsupported }

// CheckNamedValue 接受任意参数类型（与 pgx stdlib 一致），参数原样记录。
func (c *conn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c *conn) Ping(context.Context) error {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	return c.d.pingErr
}

func (c *conn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	if err := next(&c.d.beginErrs); err != nil {
		return nil, err
	}
	c.d.txs = append(c.d.txs, Tx{Isolation: sql.IsolationLevel(opts.Isolation), ReadOnly: opts.ReadOnly})
	c.tx = len(c.d.txs)
	return &tx{c: c}, nil
}

func (c *conn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	r := c.d.match(c, query, args)
	if r == nil {
		return driver.RowsAffected(0), nil
	}
	if r.err != nil {
		return nil, r.err
	}
	return driver.RowsAffected(r.affected), nil
}

func (c *conn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	r := c.d.match(c, query, args)
	if r == nil {
		return &rows{}, nil
	}
	if r.err != nil {
		return nil, r.err
	}
	for i, row := range r.rows {
		if len(row) != len(r.columns) {
			return nil, fmt.Errorf("dbtest: 规则 %q 第 %d 行有 %d 个值，列数为 %d", r.re, i, len(row), len(r.columns))
		}
	}
	return &rows{columns: r.columns, rows: r.rows, err: r.rowsErr}, nil
}

// tx 是假事务。
type tx struct{ c *conn }

func (t *tx) Commit() error {
	d := t.c.d
	d.mu.Lock()
	defer d.mu.Unlock()
	d.txs[t.c.tx-1].Committed = true
	t.c.tx = 0
	return next(&d.commitErrs)
}

func (t *tx) Rollback() error {
	d := t.c.d
	d.mu.Lock()
	defer d.mu.Unlock()
	d.txs[t.c.tx-1].RolledBack = true
	t.c.tx = 0
	return next(&d.rollbackErrs)
}

// rows 是预设的结果集。
type rows struct {
	columns []string
	rows    [][]driver.Value
	err     error
	next    int
}

func (r *rows) Columns() []string { return r.columns }

func (r *rows) Close() error { return nil }

func (r *rows) Next(dest []driver.Value) error {
	if r.next >= len(r.rows) {
		if r.err != nil {
			return r.err
		}
		return io.EOF
	}
	copy(dest, r.rows[r.next])
	r.next++
	return nil
}
