---
paths:
  - "api/proto/**"
  - "services/apigw/server/**"
  - "services/iam/internal/data/catalog/**"
  - "test/internal/p3routes/**"
---

# API 契约与权限目录

- 响应中的密钥、令牌、验证码答案和预签名地址标注 `SENSITIVITY_SECRET`。网关据此决定是否缓存响应用于幂等回放（API-82），审计据此脱敏，漏标没有检查能发现。
- 创建时必填、更新时可省略的字段由 biz 校验必填，不在 proto 中要求非空（API-113）。proto 校验不看更新掩码，否则只改其他字段的 PATCH 会被拒绝。
- 修改 `services/iam/internal/data/catalog` 下的角色模板或菜单时递增 `catalog_version`，同一批权限码一次合入。已同步到该版本的租户不会再次同步，分批补充会漏掉它们。

## 新增对外 RPC

1. 修改 proto 和同目录的 `errors.proto`，运行 `make generate`。
2. 在 `services/apigw/server/backends.go` 登记服务，更新 `services/apigw/server/backends_test.go` 和 `services/apigw/server/register_docs_test.go`。只有契约、尚未实现的服务登记到 `services/apigw/server/p4_contract_test.go`。两处都漏时不会报错。
3. 新后端还要改 `services/apigw/conf/conf.go`、`configs/apigw.yaml`、`deploy/helm/starling/templates/_workloads.tpl` 和 `test/helm/access_test.go`。
4. 在 iam 的 `services/iam/internal/data/catalog/menus.yaml` 与 `services/iam/internal/data/catalog/role_templates.yaml` 登记权限码。
5. 补领域错误、英文消息，以及缺少权限和跨租户访问的用例。rule、alarm、notify 和 data 的对外接口还要更新 `test/internal/p3routes/routes_test.go` 中的数量。

## 新增内部 RPC

1. 在被调方的配置中登记允许的调用方，新调用方还要登记令牌公钥和 Helm 调用关系。
2. 更新 `test/internal/p3routes/routes_test.go` 中的数量，它不包含 pki、processor 和 ota。只有契约、尚未实现的方法登记到 `pendingInternalMethods`。
