package db

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeProvider 记录调用并返回预置结果。
type fakeProvider struct {
	calls    []string
	results  []*goose.MigrationResult
	one      *goose.MigrationResult
	err      error
	downErr  error
	status   []*goose.MigrationStatus
	version  int64
	closeErr error
}

func (f *fakeProvider) Up(context.Context) ([]*goose.MigrationResult, error) {
	f.calls = append(f.calls, "up")
	return f.results, f.err
}

func (f *fakeProvider) UpByOne(context.Context) (*goose.MigrationResult, error) {
	f.calls = append(f.calls, "up-by-one")
	return f.one, f.err
}

func (f *fakeProvider) UpTo(_ context.Context, v int64) ([]*goose.MigrationResult, error) {
	f.calls = append(f.calls, "up-to:"+itoa(v))
	return f.results, f.err
}

func (f *fakeProvider) Down(context.Context) (*goose.MigrationResult, error) {
	f.calls = append(f.calls, "down")
	return f.one, f.downErr
}

func (f *fakeProvider) DownTo(_ context.Context, v int64) ([]*goose.MigrationResult, error) {
	f.calls = append(f.calls, "down-to:"+itoa(v))
	return f.results, f.err
}

func (f *fakeProvider) Status(context.Context) ([]*goose.MigrationStatus, error) {
	f.calls = append(f.calls, "status")
	return f.status, f.err
}

func (f *fakeProvider) GetDBVersion(context.Context) (int64, error) {
	f.calls = append(f.calls, "version")
	return f.version, f.err
}

func (f *fakeProvider) Close() error { return f.closeErr }

func itoa(v int64) string { return strconv.FormatInt(v, 10) }

func result(version int64, path, dir string, err error) *goose.MigrationResult {
	return &goose.MigrationResult{
		Source:    &goose.Source{Type: goose.TypeSQL, Path: path, Version: version},
		Duration:  1500 * time.Microsecond,
		Direction: dir,
		Error:     err,
	}
}

func TestMigratorRun(t *testing.T) {
	applied := time.Date(2026, 11, 8, 1, 2, 3, 0, time.UTC)
	tests := []struct {
		name      string
		args      []string
		provider  *fakeProvider
		prod      bool
		wantCalls []string
		wantOut   []string
		wantErr   string
	}{
		{
			name: "up", args: []string{"up"},
			provider:  &fakeProvider{results: []*goose.MigrationResult{result(1, "00001_a.sql", "up", nil)}},
			wantCalls: []string{"up"}, wantOut: []string{"OK     up   00001_a.sql (2ms)"},
		},
		{
			name: "up nothing", args: []string{"up"}, provider: &fakeProvider{},
			wantCalls: []string{"up"}, wantOut: []string{"没有可执行的迁移"},
		},
		{
			name: "up-to", args: []string{"up-to", "5"}, provider: &fakeProvider{},
			wantCalls: []string{"up-to:5"},
		},
		{name: "up-to bad version", args: []string{"up-to", "x"}, provider: &fakeProvider{}, wantErr: "版本号非法"},
		{name: "up-to negative", args: []string{"up-to", "-1"}, provider: &fakeProvider{}, wantErr: "版本号非法"},
		{
			name: "down", args: []string{"down"},
			provider:  &fakeProvider{one: result(2, "00002_b.sql", "down", nil)},
			wantCalls: []string{"down"}, wantOut: []string{"OK     down 00002_b.sql"},
		},
		{
			name: "down nothing", args: []string{"down"}, provider: &fakeProvider{downErr: goose.ErrNoNextVersion},
			wantCalls: []string{"down"}, wantOut: []string{"没有可执行的迁移"},
		},
		{
			name: "down-to", args: []string{"down-to", "3"}, provider: &fakeProvider{},
			wantCalls: []string{"down-to:3"},
		},
		{
			name: "redo", args: []string{"redo"}, provider: &fakeProvider{one: result(2, "00002_b.sql", "up", nil)},
			wantCalls: []string{"down", "up-by-one"},
		},
		{
			name: "redo down fails", args: []string{"redo"}, provider: &fakeProvider{downErr: errors.New("boom")},
			wantCalls: []string{"down"}, wantErr: "boom",
		},
		{name: "reset", args: []string{"reset"}, provider: &fakeProvider{}, wantCalls: []string{"down-to:0"}},
		{
			name: "status", args: []string{"status"},
			provider: &fakeProvider{status: []*goose.MigrationStatus{
				{Source: &goose.Source{Path: "00001_a.sql", Version: 1}, State: goose.StateApplied, AppliedAt: applied},
				{Source: &goose.Source{Version: 2}, State: goose.StatePending},
				{State: goose.StatePending},
			}},
			wantCalls: []string{"status"},
			wantOut:   []string{"applied  2026-11-08T01:02:03Z", "00001_a.sql", "pending  -", " 2\n", " -\n"},
		},
		{name: "status error", args: []string{"status"}, provider: &fakeProvider{err: errors.New("x")}, wantErr: "查询迁移状态"},
		{
			name: "version", args: []string{"version"}, provider: &fakeProvider{version: 20261108},
			wantCalls: []string{"version"}, wantOut: []string{"当前版本：20261108"},
		},
		{name: "version error", args: []string{"version"}, provider: &fakeProvider{err: errors.New("x")}, wantErr: "查询迁移版本"},
		{
			name: "partial failure", args: []string{"up"},
			provider: &fakeProvider{err: &goose.PartialError{
				Applied: []*goose.MigrationResult{result(1, "00001_a.sql", "up", nil)},
				Failed:  result(2, "00002_b.sql", "up", errors.New("syntax error")),
				Err:     errors.New("syntax error"),
			}},
			wantCalls: []string{"up"},
			wantOut:   []string{"OK     up   00001_a.sql", "FAILED up   00002_b.sql"},
			wantErr:   "执行迁移",
		},
		{name: "no args", args: nil, provider: &fakeProvider{}, wantErr: "缺少迁移子命令"},
		{name: "unknown", args: []string{"sideways"}, provider: &fakeProvider{}, wantErr: "未知的迁移子命令"},
		{name: "extra arg", args: []string{"up", "1"}, provider: &fakeProvider{}, wantErr: "需要 0 个参数"},
		{name: "prod down", args: []string{"down"}, provider: &fakeProvider{}, prod: true, wantErr: "生产环境禁止"},
		{name: "prod reset", args: []string{"reset"}, provider: &fakeProvider{}, prod: true, wantErr: "生产环境禁止"},
		{name: "prod up allowed", args: []string{"up"}, provider: &fakeProvider{}, prod: true, wantCalls: []string{"up"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			m := &Migrator{provider: tt.provider, out: &out, production: tt.prod}
			err := m.Run(t.Context(), tt.args)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			if tt.wantCalls != nil {
				assert.Equal(t, tt.wantCalls, tt.provider.calls)
			}
			for _, s := range tt.wantOut {
				assert.Contains(t, out.String(), s)
			}
		})
	}
}

func TestMigratorProductionSentinel(t *testing.T) {
	t.Parallel()
	m := &Migrator{provider: &fakeProvider{}, out: &bytes.Buffer{}, production: true}
	require.ErrorIs(t, m.Run(t.Context(), []string{"redo"}), ErrDestructiveMigration)
}

func TestMigratorClose(t *testing.T) {
	t.Parallel()
	m := &Migrator{provider: &fakeProvider{closeErr: errors.New("p")}}
	require.ErrorContains(t, m.Close(), "关闭迁移器")
	m = &Migrator{provider: &fakeProvider{}}
	require.NoError(t, m.Close())
}

// goose 在构造 Provider 时只解析迁移文件，不访问数据库，因此可以用未连接的 *sql.DB 验证装配。
func TestNewMigratorAndOpen(t *testing.T) {
	t.Parallel()
	fsys := fstest.MapFS{
		"00001_create.sql": {Data: []byte("-- +goose Up\nSELECT 1;\n-- +goose Down\nSELECT 1;\n")},
	}
	cfg := validConfig()
	m, err := OpenMigrator(cfg, fsys, WithOutput(&bytes.Buffer{}), WithProduction(true),
		WithMigrationLogger(nil), WithGoMigrations(goose.NewGoMigration(2, nil, nil)))
	require.NoError(t, err)
	assert.True(t, m.production)
	require.NoError(t, m.Close())

	_, err = OpenMigrator(Config{}, fsys)
	require.ErrorContains(t, err, "配置非法")

	pc, err := cfg.poolConfig()
	require.NoError(t, err)
	sqlDB := stdlib.OpenDB(*pc.ConnConfig)
	t.Cleanup(func() { _ = sqlDB.Close() })
	_, err = NewMigrator(sqlDB, fstest.MapFS{})
	require.ErrorContains(t, err, "创建迁移器")
	_, err = OpenMigrator(cfg, fstest.MapFS{"00001_bad.sql": {Data: []byte("x")}},
		WithGoMigrations(goose.NewGoMigration(1, nil, nil)))
	require.ErrorContains(t, err, "创建迁移器")
}

func TestMigrateFunc(t *testing.T) {
	t.Parallel()
	fsys := fstest.MapFS{"00001_a.sql": {Data: []byte("-- +goose Up\nSELECT 1;\n")}}
	fn := MigrateFunc(fsys, func(string) (Config, bool, error) { return Config{}, false, errors.New("bad yaml") })
	require.ErrorContains(t, fn(t.Context(), "x.yaml", []string{"up"}), "加载迁移配置")
	fn = MigrateFunc(fsys, func(string) (Config, bool, error) { return Config{}, true, nil })
	require.ErrorContains(t, fn(t.Context(), "x.yaml", []string{"up"}), "配置非法")
	// 生产模式在连接数据库之前就拒绝回退类命令。
	fn = MigrateFunc(fsys, func(string) (Config, bool, error) { return validConfig(), true, nil })
	require.ErrorIs(t, fn(t.Context(), "x.yaml", []string{"reset"}), ErrDestructiveMigration)
}
