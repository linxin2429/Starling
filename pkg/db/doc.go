// Package db 是平台统一的 PostgreSQL 访问基础库（pgx v5），供各服务的 internal/data 层使用。
//
// 主要能力（规则编号见 docs/standards/database-postgresql.md）：
//
//   - Open：按 Config 创建连接池，下发超时与 application_name，接入 OTel 追踪与 iot_db_pool_* 指标；
//   - DB.InTx：事务入口。事务放入 ctx，DB 自身实现 sqlc 所需的 DBTX 接口（Querier），仓储调用自动加入当前事务；
//     事务开始时按 ctx 设置 app.tenant_id（PG-24），缺租户时返回 ErrTenantRequired（只访问平台级表的事务用
//     TenantOptional 豁免），遇到 40001 / 40P01 时退避重试（PG-44）；DB.Tx 按库取出 ctx 中的事务（outbox 使用）；
//   - WithTenant / AsPlatform：在 ctx 中显式指定租户或进入平台模式（PG-28）；
//   - MapError：把 pgx / PostgreSQL 错误映射为 errorx 领域错误；
//   - EnableRLS：生成 ENABLE + FORCE ROW LEVEL SECURITY 与租户策略 SQL（PG-22、PG-23）；
//   - Migrator：基于 goose v3 Provider 与会话级 advisory lock 的迁移器，可直接接入 cli.Spec.Migrate；
//   - Partman：按月 RANGE 分区的预建与过期清理（PG-58 至 PG-60）。
//
// 典型用法（data 层）：
//
//	pool, err := db.Open(ctx, cfg.DB, db.WithRegisterer(a.Metrics()))
//	if err != nil { return err }
//	a.OnStop("postgres", func(context.Context) error { pool.Close(); return nil })
//	a.Health().Register(pool.Checker())
//	q := sqlcgen.New(pool)                       // DB 实现 sqlc 的 DBTX
//	err = pool.InTx(ctx, func(ctx context.Context) error {
//		_, err := q.CreateDevice(ctx, params)    // 自动使用 ctx 中的事务
//		return err
//	})
package db
