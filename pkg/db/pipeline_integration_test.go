//go:build integration

package db_test

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	insertSQL = `INSERT INTO device (id, tenant_id, product_id, name, created_by, updated_by)
VALUES (?, ?, ?, ?, 'system:test', 'system:test')`
	lockSQL   = "SELECT revision FROM device WHERE tenant_id = ? AND id = ? FOR UPDATE"
	updateSQL = "UPDATE device SET revision = ? WHERE tenant_id = ? AND id = ?"
)

func scanInto(dest ...any) func(db.Row) error {
	return func(r db.Row) error { return r.Scan(dest...) }
}

func revision(ctx context.Context, t *testing.T, pool *db.DB, id uuid.UUID) int64 {
	t.Helper()
	var n int64
	require.NoError(t, pool.ReadRow(ctx, scanInto(&n), "SELECT revision FROM device WHERE id = ?", id))
	return n
}

// 只有写入的事务一次往返完成，「锁定、计算、写回」两次往返完成；往返数以 BATCH span 计。
func TestPipelineRoundTrips(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	reg := prometheus.NewRegistry()
	app := open(t, config(d.AppDSN, d.Password, nil), db.WithName("app"), db.WithTracerProvider(tp), db.WithRegisterer(reg))
	statements := func() []int {
		var sizes []int
		for _, s := range rec.Ended() {
			if s.Name() == "BATCH" {
				sizes = append(sizes, len(s.Events()))
			} else {
				assert.Equal(t, "CONNECT", s.Name(), "没有批次之外的语句")
			}
		}
		rec.Reset()
		return sizes
	}
	id, other := idgen.New(), idgen.New()
	require.NoError(t, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
		if err := p.Writes(ctx).Exec(insertSQL, id, tenantA, product, "p-1").Error; err != nil {
			return err
		}
		return p.Writes(ctx).Exec(insertSQL, other, tenantA, product, "p-2").Error
	}))
	assert.Equal(t, []int{5}, statements(), "BEGIN、租户上下文、两条写入与 COMMIT 在一次往返中完成")

	require.NoError(t, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
		var n int64
		if err := p.QueryRow(ctx, scanInto(&n), lockSQL, tenantA, id); err != nil {
			return err
		}
		return p.Writes(ctx).Exec(updateSQL, n+1, tenantA, id).Error
	}))
	assert.Equal(t, []int{3, 2}, statements(), "锁定读取与写回提交各一次往返")

	assert.Equal(t, int64(2), revision(ctx, t, app, id))
	assert.Equal(t, int64(1), revision(ctx, t, app, other))
	assert.Equal(t, []int{4, 4}, statements(), "只读查询一次往返")
	assert.InDelta(t, 4, gatherCounter(t, reg, "iot_db_tx_total"), 0)

	var mode string
	require.NoError(t, app.ReadRow(ctx, scanInto(&mode), "SELECT current_setting('plan_cache_mode')"))
	assert.Equal(t, "force_generic_plan", mode)
	require.NoError(t, app.InTx(ctx, func(ctx context.Context) error {
		return scanOne(ctx, app, &mode, "SELECT current_setting('plan_cache_mode')")
	}))
	assert.Equal(t, "auto", mode, "只在管道化事务内生效，不影响复用同一连接的其他事务")
}

// Query 逐行读取，Keep 只丢弃失败的一组写入。
func TestPipelineGroups(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	app := open(t, config(d.AppDSN, d.Password, nil))
	ids := []uuid.UUID{idgen.New(), idgen.New(), idgen.New()}
	errBoom := errors.New("boom")
	require.NoError(t, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
		for i, id := range ids {
			err := p.Keep(func() error {
				err := p.Writes(ctx).Exec(insertSQL, id, tenantA, product, "p-"+id.String()).Error
				if i == 1 {
					return errors.Join(err, errBoom)
				}
				return err
			})
			if i == 1 {
				require.ErrorIs(t, err, errBoom)
			} else {
				require.NoError(t, err)
			}
		}
		var got []uuid.UUID
		err := p.Query(ctx, func(r db.Row) error {
			var id uuid.UUID
			err := r.Scan(&id)
			got = append(got, id)
			return err
		}, "SELECT id FROM device WHERE id = ANY(?) ORDER BY id", db.Array(ids))
		assert.Equal(t, []uuid.UUID{ids[0], ids[2]}, got)
		return err
	}))
	for name, tt := range map[string]struct {
		query string
		scan  func(db.Row) error
	}{
		"读取失败": {"SELECT id FROM device", func(db.Row) error { return errBoom }},
		"执行失败": {"SELECT 1 / (revision - 1) FROM device", func(r db.Row) error { return r.Scan(new(int64)) }},
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
				return p.Query(ctx, tt.scan, tt.query)
			}))
			assert.Equal(t, int64(1), revision(ctx, t, app, ids[0]), "连接可以继续使用")
		})
	}
}

// 并发递增同一行不丢失更新。
func TestPipelineConcurrentUpdate(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	app := open(t, config(d.AppDSN, d.Password, nil))
	id := idgen.New()
	require.NoError(t, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
		return p.Writes(ctx).Exec(insertSQL, id, tenantA, product, "p-1").Error
	}))
	const workers, rounds = 8, 25
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			var err error
			for range rounds {
				err = errors.Join(err, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
					var n int64
					if err := p.QueryRow(ctx, scanInto(&n), lockSQL, tenantA, id); err != nil {
						return err
					}
					return p.Writes(ctx).Exec(updateSQL, n+1, tenantA, id).Error
				}))
			}
			errs <- err
		})
	}
	wg.Wait()
	for range workers {
		require.NoError(t, <-errs)
	}
	assert.Equal(t, int64(1+workers*rounds), revision(ctx, t, app, id))
}

func TestPipelineIsolation(t *testing.T) {
	d := setup(t)
	ctx := t.Context()
	app := open(t, config(d.AppDSN, d.Password, nil))
	ctxA, ctxB := db.WithTenant(ctx, tenantA), db.WithTenant(ctx, tenantB)
	id := idgen.New()
	insert := func(ctx context.Context) error {
		return app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
			return p.Writes(ctx).Exec(insertSQL, id, tenantA, product, "p-1").Error
		})
	}
	err := insert(ctxB)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "写入其他租户的数据被拒绝")
	require.NoError(t, insert(ctxA))
	var n int
	require.NoError(t, app.ReadRow(ctxB, scanInto(&n), "SELECT count(*) FROM device"))
	assert.Zero(t, n)
	require.ErrorIs(t, app.ReadRow(ctxB, scanInto(&n), "SELECT revision FROM device WHERE id = ?", id), sql.ErrNoRows)
	assert.True(t, db.IsTenantRequired(insert(ctx)))

	require.ErrorIs(t, app.ReadRow(db.AsPlatform(ctx), scanInto(&n), "SELECT 1"), db.ErrPlatformNotAllowed)
	platform := open(t, config(d.PlatformDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true }))
	require.NoError(t, platform.ReadRow(db.AsPlatform(ctx), scanInto(&n), "SELECT count(*) FROM device"))
	assert.Equal(t, 1, n)
	bare, err := db.FromSQLDB(sql.OpenDB(nil), db.DefaultConfig("it"))
	require.NoError(t, err)
	require.Error(t, bare.ReadRow(ctxA, scanInto(&n), "SELECT 1"), "没有 pgx 连接池时不支持")
}

// 失败的事务全部回滚，且不影响连接继续使用。
func TestPipelineFailures(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	app := open(t, config(d.AppDSN, d.Password, func(c *db.Config) { c.MaxConns = 1 }))
	id := idgen.New()
	backend := func() (pid int) {
		t.Helper()
		require.NoError(t, app.ReadRow(ctx, scanInto(&pid), "SELECT pg_backend_pid()"))
		return pid
	}
	first := func(p *db.Pipeline) error {
		return p.Writes(ctx).Exec(insertSQL, id, tenantA, product, "p-1").Error
	}
	absent := func(t *testing.T) {
		t.Helper()
		var n int
		require.NoError(t, app.ReadRow(ctx, scanInto(&n), "SELECT count(*) FROM device"))
		assert.Zero(t, n)
	}
	errBoom := errors.New("boom")
	pid := backend()
	for name, tt := range map[string]struct {
		run  func(p *db.Pipeline) error
		want func(t *testing.T, err error)
	}{
		"业务错误": {
			run: func(p *db.Pipeline) error {
				var n int
				if err := errors.Join(first(p), p.QueryRow(ctx, scanInto(&n), "SELECT count(*) FROM device")); err != nil {
					return err
				}
				assert.Equal(t, 1, n, "排队的写入先于查询执行")
				return errBoom
			},
			want: func(t *testing.T, err error) { t.Helper(); require.ErrorIs(t, err, errBoom) },
		},
		"没有发送语句前的业务错误": {
			run:  func(p *db.Pipeline) error { return errors.Join(first(p), errBoom) },
			want: func(t *testing.T, err error) { t.Helper(); require.ErrorIs(t, err, errBoom) },
		},
		"唯一约束": {
			run: func(p *db.Pipeline) error {
				return errors.Join(first(p), p.Writes(ctx).Exec(insertSQL, idgen.New(), tenantA, product, "p-1").Error)
			},
			want: func(t *testing.T, err error) {
				t.Helper()
				assert.Equal(t, errorx.CodeAlreadyExists, errorx.CodeOf(err))
				assert.Equal(t, "uk_device_product_id_name", errorx.From(err).Metadata()[db.MetaConstraint])
			},
		},
		"查询失败": {
			run: func(p *db.Pipeline) error {
				return errors.Join(first(p), p.QueryRow(ctx, scanInto(new(int)), "SELECT 1/0"))
			},
			want: func(t *testing.T, err error) { t.Helper(); assert.Equal(t, "22012", db.SQLState(err)) },
		},
		"参数无法编码": {
			run: func(p *db.Pipeline) error {
				return errors.Join(first(p), p.Writes(ctx).Exec(updateSQL, "不是数字", tenantA, id).Error)
			},
			want: func(t *testing.T, err error) { t.Helper(); require.Error(t, err) },
		},
		"写入句柄执行查询": {
			run: func(p *db.Pipeline) error {
				var ids []uuid.UUID
				require.Error(t, p.Writes(ctx).Raw("SELECT id FROM device").Scan(&ids).Error)
				return p.Writes(ctx).Raw("SELECT id FROM device").Row().Scan(&id)
			},
			want: func(t *testing.T, err error) { t.Helper(); require.ErrorContains(t, err, "Pipeline.QueryRow") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := app.InPipeline(ctx, func(_ context.Context, p *db.Pipeline) error { return tt.run(p) })
			tt.want(t, err)
			assert.False(t, db.IsCommitUnknown(err), "确定没有提交")
			absent(t)
			assert.Equal(t, pid, backend(), "回滚后继续使用同一个连接")
		})
	}
	t.Run("没有行", func(t *testing.T) {
		require.NoError(t, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
			require.ErrorIs(t, p.QueryRow(ctx, scanInto(new(int64)), lockSQL, tenantA, id), sql.ErrNoRows)
			return nil
		}), "查询没有行不影响事务")
		assert.Equal(t, pid, backend())
	})
	t.Run("只读查询不能写入", func(t *testing.T) {
		err := app.ReadRow(ctx, scanInto(new(uuid.UUID)), insertSQL+" RETURNING id", id, tenantA, product, "p-1")
		assert.Equal(t, "25006", db.SQLState(err))
		absent(t)
	})
	t.Run("发生 panic", func(t *testing.T) {
		assert.Panics(t, func() {
			_ = app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
				require.NoError(t, first(p))
				require.NoError(t, p.QueryRow(ctx, scanInto(new(int)), "SELECT 1"))
				panic("boom")
			})
		})
		absent(t)
		assert.NotEqual(t, pid, backend(), "事务未结束的连接不再复用")
	})
	t.Run("提交结果未知", func(t *testing.T) {
		err := app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
			return errors.Join(first(p), p.Writes(ctx).Exec("SELECT pg_terminate_backend(pg_backend_pid())").Error)
		})
		assert.True(t, db.IsCommitUnknown(err), "COMMIT 发出后连接中断：%v", err)
		absent(t)
	})
	t.Run("发送前 ctx 已结束", func(t *testing.T) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		err := app.InPipeline(canceled, func(_ context.Context, p *db.Pipeline) error { return first(p) })
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, db.IsCommitUnknown(err))
		absent(t)
	})
}
