---
paths:
  - "deploy/compose/**"
  - "deploy/helm/**"
  - "deploy/postgres/**"
  - "deploy/valkey/**"
  - "configs/**"
  - "services/*/conf/**"
  - "test/helm/**"
---

# 部署与配置

- 改 Compose 后也要运行 `make lint-helm`。`test/helm` 会展开 Compose 配置，而 `make ci` 不包含它（0271）。
- 新增配置项时，用测试断言它确实生效。`pkg/conf` 不会报告不认识的键，层级写错时静默使用默认值。
- 给 `deploy/compose/init-p3.sh` 增加口令时，同时处理已有环境。材料只在目录不存在时生成，直接加入清单会使旧环境的 `make env` 失败。
- `!reset` 直接写在各个服务中，不放进锚点。Compose 2.38 不保证它对每个引用都生效。
- `deploy/postgres/initdb/10-iot-databases.sh` 只在空数据卷上自动执行。新增账号时，写明已有环境怎样补建。

## 新增服务

1. 在 `configs/` 下新增配置，在 Makefile 登记签名密钥和镜像。
2. 更新 `deploy/compose/docker-compose.yaml`、`deploy/compose/docker-compose.load.yaml`、`deploy/compose/.env.example` 和 `deploy/compose/smoke.sh`。
3. 更新 `deploy/helm/starling/values.yaml`、`deploy/helm/starling/values.schema.json`，以及 `deploy/helm/starling/templates` 下的 `_workloads.tpl`、`_helpers.tpl`、`network.yaml`、`services.yaml`、`autoscaling.yaml` 和 `migrate.yaml`。
4. 在被调方登记调用方和令牌公钥，在 `deploy/observability/prometheus/prometheus.yaml` 增加抓取任务。
5. 更新 `test/helm` 下的用例。
