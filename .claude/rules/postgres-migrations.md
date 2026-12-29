---
paths:
  - "services/*/internal/data/migrations/**"
---

# PostgreSQL 迁移

完整规则见 `docs/standards/database-postgresql.md` 的 PG-48～PG-57。以下几点空库测试发现不了。

- 新版本号要大于本服务已有的全部版本，包括 `.go` 文件里的 Go 迁移。迁移器没有开启乱序执行，已升级的库会拒绝较小的版本号，空库测试却能通过。分支合入前重新核对一次。
- 平台账号的权限写在 Go 迁移里，先 `REVOKE ALL` 再按列 `GRANT`。测试库默认给平台账号全部读写权限，生产库不给，漏写时测试照样通过。写法参考 `services/device/internal/data/migrations/migrations.go` 的 `scopeGrants`。
- 分区表在 `PartitionSpec` 中写明 `RLS` 和 `Grants`。新分区按默认权限获得读写权限，不受父表 `REVOKE` 约束。
- 并发建索引失败后，先删除残留的 INVALID 索引再重试（PG-55）。`IF NOT EXISTS` 会跳过残留索引，看起来像是成功了。
- 新增租户表时，用 `CheckTenantIsolation` 验证跨租户读写确实被拒绝。有的服务只检查表是否启用了 RLS，这不能说明策略写得正确。
