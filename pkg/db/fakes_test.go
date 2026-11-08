package db

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// call 记录一次语句调用。
type call struct {
	target string // pool 或 tx
	sql    string
	args   []any
}

// recorder 记录全部调用，并发安全。
type recorder struct {
	mu    sync.Mutex
	calls []call
}

func (r *recorder) add(c call) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, c)
}

func (r *recorder) all() []call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]call(nil), r.calls...)
}

// fakeTx 是 pgx.Tx 的假实现：内嵌接口只为满足方法集，未覆盖的方法不会被调用。
type fakeTx struct {
	pgx.Tx
	rec         *recorder
	execErr     error
	commitErr   error
	rollbackErr error
	committed   bool
	rolledBack  bool
}

func (t *fakeTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	t.rec.add(call{target: "tx", sql: sql, args: args})
	return pgconn.NewCommandTag("SELECT 1"), t.execErr
}

func (t *fakeTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	t.rec.add(call{target: "tx", sql: sql, args: args})
	return &fakeRows{}, nil
}

func (t *fakeTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	t.rec.add(call{target: "tx", sql: sql, args: args})
	return &fakeRows{}
}

func (t *fakeTx) CopyFrom(_ context.Context, table pgx.Identifier, _ []string, _ pgx.CopyFromSource) (int64, error) {
	t.rec.add(call{target: "tx", sql: "COPY " + table.Sanitize()})
	return 1, nil
}

func (t *fakeTx) SendBatch(_ context.Context, _ *pgx.Batch) pgx.BatchResults {
	t.rec.add(call{target: "tx", sql: "BATCH"})
	return nil
}

func (t *fakeTx) Commit(context.Context) error {
	t.committed = true
	return t.commitErr
}

func (t *fakeTx) Rollback(context.Context) error {
	if t.committed {
		return pgx.ErrTxClosed
	}
	t.rolledBack = true
	return t.rollbackErr
}

// fakePool 是 pgxPool 的假实现：每次 BeginTx 由 newTx 构造事务。
type fakePool struct {
	mu       sync.Mutex
	rec      recorder
	beginErr error
	pingErr  error
	txs      []*fakeTx
	txOpts   []pgx.TxOptions
	newTx    func(attempt int) *fakeTx
	closed   bool
}

func (p *fakePool) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	p.rec.add(call{target: "pool", sql: sql, args: args})
	return pgconn.NewCommandTag("SELECT 1"), nil
}

func (p *fakePool) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	p.rec.add(call{target: "pool", sql: sql, args: args})
	return &fakeRows{}, nil
}

func (p *fakePool) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	p.rec.add(call{target: "pool", sql: sql, args: args})
	return &fakeRows{}
}

func (p *fakePool) CopyFrom(_ context.Context, table pgx.Identifier, _ []string, _ pgx.CopyFromSource) (int64, error) {
	p.rec.add(call{target: "pool", sql: "COPY " + table.Sanitize()})
	return 2, nil
}

func (p *fakePool) SendBatch(_ context.Context, _ *pgx.Batch) pgx.BatchResults {
	p.rec.add(call{target: "pool", sql: "BATCH"})
	return nil
}

func (p *fakePool) BeginTx(_ context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.beginErr != nil {
		return nil, p.beginErr
	}
	var tx *fakeTx
	if p.newTx != nil {
		tx = p.newTx(len(p.txs))
	} else {
		tx = &fakeTx{}
	}
	tx.rec = &p.rec
	p.txs = append(p.txs, tx)
	p.txOpts = append(p.txOpts, opts)
	return tx, nil
}

func (p *fakePool) Ping(context.Context) error { return p.pingErr }

func (p *fakePool) Close() { p.closed = true }

func (p *fakePool) begins() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.txs)
}

// fakeRows 是 pgx.Rows / pgx.Row 的假实现，按行返回预置的值。
type fakeRows struct {
	pgx.Rows
	data    [][]any
	idx     int
	err     error
	scanErr error
	closed  bool
}

func (r *fakeRows) Next() bool {
	if r.idx >= len(r.data) {
		return false
	}
	r.idx++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	if r.idx == 0 || r.idx > len(r.data) {
		return pgx.ErrNoRows
	}
	row := r.data[r.idx-1]
	if len(row) != len(dest) {
		return fmt.Errorf("列数不匹配：%d != %d", len(row), len(dest))
	}
	for i, d := range dest {
		switch p := d.(type) {
		case *string:
			*p = row[i].(string)
		case *bool:
			*p = row[i].(bool)
		default:
			return errors.New("不支持的扫描类型")
		}
	}
	return nil
}

func (r *fakeRows) Err() error { return r.err }

func (r *fakeRows) Close() { r.closed = true }

// pgErr 构造指定 SQLSTATE 的服务端错误。
func pgErr(code string) error {
	return &pgconn.PgError{Code: code, Message: "test " + code}
}
