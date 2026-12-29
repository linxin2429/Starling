# P1 至 P3 全栈验收

[p1-e2e.yml](../../.github/workflows/p1-e2e.yml) 沿用原工作流名，提供夜间和手动两种入口。工作流进入默认分支并启用 Actions 后，按 UTC 18:17（北京时间次日 02:17）调度。在 Actions 中选择 `p1-e2e`，通过 **Run workflow** 可对受信任的版本手动验收。普通 PR 和发布流程继续使用各自的门禁。

## 验收范围

| 阶段 | 成功条件 |
|---|---|
| 准备与启动 | 生成临时密钥。Compose 预拉取所有 profile 的第三方镜像，跳过带构建定义和禁止拉取的镜像。按 `make up` 构建当前提交的服务，完成迁移、初始化并等待健康检查 |
| 分区维护 | 冷启动迁移通过后执行 `make partitions`，复核 scheduler、rule、alarm、notify 的迁移账号和月分区维护 |
| 种子 | 分两次执行 `make seed`，要求首次写入和已有数据下的重入都成功 |
| 冒烟与观测 | `make smoke` 检查存储、权限、服务健康与观测组件。`make verify-obs` 验证 obsdemo 的指标样本、追踪和日志关联 |
| 业务与安全 | `make e2e` 在竞态检测下运行 `test/e2e/...`。按包串行运行，减少网关租户状态重建对并行安全用例的影响 |
| 结果与回收 | 对照同一版本的 `-list ^Test` 清单，检查业务包、安全包、全部包级结果和顶层用例。任一子用例跳过也会失败。回收项目卷、网络、容器、凭据与临时输出 |

P2 增加两台 MQTT 接入节点、两个脚本池、processor、command、scheduler、data-api、data-writer 与 push。种子重复执行后，`make e2e` 通过 SDK 上报和接收指令，经 apigw 核对读写、权限与任务结果，直接连接 push 检查 WS、SSE。证书使用本轮生成的 MQTT 开发根。不要跳过 `make env` 或复制旧工作区的密钥。

P3 新增规则、告警、站内信、分析、托管订阅和安全用例。重复种子检查 `p3subscriber` 仅在开发环境使用的固定租户身份。受信 HTTPS 与 WSS 入口共用本轮生成的独立开发 CA。验收不授权真实外发，也不默认配置设备许可。模拟设备获批后的复验和分批放行专项见 [P3 功能验收](p3-acceptance.md)。

**整套用例只在独立、可回收的环境执行。** [测试脚本](../../test/e2e/run.sh)先运行常规业务与安全用例，全部通过才单独注入 `TestDataDLQOverGateway` 所需的截断消息。该消息会在 EVENTS 留下不可自动修复的处理缺口。核验脚本检查最后一次注入和两轮主包结果。显式选集及枚举不会追加未请求的注入。

即使单独选择此用例，也要通过本机 Docker 的 Unix socket 核对目标。允许的 Compose 项目名为下方生成的 `starling-check-` 加六位小写字母或数字、`starling-p3-check`（可再接连字符与数字）和 CI 的 `starling-e2e-数字-数字`。不要给日常项目改名来运行用例。

用例开始和发布截断事件前各核对一次。连接地址必须是 `127.0.0.1`，主机端口必须映射到该项目唯一运行中的 NATS 容器的 `4222/tcp`。无法核实、容器更换或发布连接断开时停止注入。此检查无法判断卷中是否有要保留的数据，仍须事先确认项目可以回收。

本工作流不执行占用独立测试集群的 [DA-9 网络隔离验收](../../test/integration/data/README.md) 或规模与故障压测。全栈业务测试通过后仍需单独核对这些结果。

工作流复用 [Makefile](../../Makefile) 的服务、镜像和连接配置。新增全栈用例放在 `test/e2e` 下，遵循[测试规范](../standards/testing.md)。缺参数时测试会调用 `t.Skipf`，只看命令退出码可能漏掉整组测试。

## 资源与隔离

- 任务独占一次性 Ubuntu 24.04 运行器，同一分支串行。只读仓库，检出后不保留访问令牌。使用 `go.work` 指定的 Go 版本，关闭全仓缓存传输。业务镜像标签、容器和卷以运行编号及重试次数区分。宿主端口和 Docker 日志目录由运行器隔离。
- Compose 同时执行的操作限制为 3。每个阶段记录工作区可用空间，低于 30 GiB 时提示检查余量。镜像、构建缓存和数据卷都需要磁盘，容量不足时按[本地环境要求](local-environment.md)在资源充足的隔离主机复现。避免在共用主机执行全局清理。
- 作业上限 120 分钟，验收步骤最多 105 分钟，健康等待最多 600 秒，每个 Go 测试包最多 30 分钟。工作流另留 5 分钟给回收步骤，初始化中途失败也会尝试回收。若运行器被强制销毁，临时磁盘随实例释放。
- 日志只显示阶段、磁盘余量、退出码与通过数量。原始输出在权限受限的临时目录中按阶段覆盖，不上传构件。失败时从失败阶段入手，切勿在公开日志粘贴 `.env`、Compose 完整配置、容器日志、请求头或响应正文。

## 本地复现

在独占 Docker 和宿主端口的临时环境中检出相同提交。使用全新工作区，确认 `deploy/compose/.env` 和 `deploy/compose/data` 均不存在。下列命令由仓库根目录的 Bash 执行，测试结果只写入本地私有文件。

以下随机项目名用于常规复现。若同一轮要做周期聚合、定时器重投或租户灰度专项，请从[P3 完整执行](p3-acceptance.md#完整执行)开始，这些专项不接受下方生成的项目名。

```bash
set -euo pipefail
umask 077
mkdir -p tmp
reports=$(mktemp -d "$PWD/tmp/p1-e2e.XXXXXX")
export TMPDIR="$reports" GOTMPDIR="$reports" COMPOSE_PARALLEL_LIMIT=3 PUSH=0
export COMPOSE_PROJECT_NAME="starling-check-${reports##*.}"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME,,}"
test ! -e deploy/compose/.env && test ! -e deploy/compose/data || exit 1
sed "s/^COMPOSE_PROJECT_NAME=.*/COMPOSE_PROJECT_NAME=$COMPOSE_PROJECT_NAME/" \
  deploy/compose/.env.example >deploy/compose/.env
make env
docker compose --project-directory deploy/compose -f deploy/compose/docker-compose.yaml \
  --env-file deploy/compose/.env --profile '*' pull --quiet --ignore-buildable
make up UP_TIMEOUT=600
make partitions
make seed
make seed
make smoke
make verify-obs
make e2e E2E_FLAGS='-json -p 1 -timeout 30m -list ^Test' >"$reports/list.json" 2>&1
make e2e E2E_FLAGS='-json -p 1 -timeout 30m' >"$reports/run.json" 2>&1
./scripts/check-e2e-results.sh "$reports/list.json" "$reports/run.json"
```

若启动失败，先用 `make ps` 确认哪个初始化任务退出异常或哪个服务未就绪。若结果不完整，先核对两次命令是否使用同一提交和相同环境，再查 `skip` 事件中的缺失变量。排查完毕，确认项目名属于本次复现，再用 `make clean-data CONFIRM=1` 删除该项目的卷，销毁临时工作区。只验证工作流和脚本时运行 `make lint-ci test-scripts` 即可，无需启动服务。
