# Starling 使用的 mochi-mqtt

本目录保留 [mochi-mqtt/server v2.7.9](https://github.com/mochi-mqtt/server/tree/5b7f94bde4072edf6db62b69345f9454cae4936f) 的库和全部库测试。基线提交为 `5b7f94bde4072edf6db62b69345f9454cae4936f`，Go 模块校验和为 `h1:y0g4vrSLAag7T07l2oCzOa/+nKVLoazKEWAArwqBNYI=`。版权与使用条件见 [MIT 许可证](LICENSE.md)。

## 接入与验证

- 保留上游模块名、Go 1.21 语言版本和依赖锁定文件。fork 独立于工作区，使用方在自己的 go.mod 中以相对路径替换 `github.com/mochi-mqtt/server/v2`。容器构建按本地替换路径收集代码。
- 在仓库根目录运行 `make lint-arch test-third-party` 核对替换路径，并以竞态检测运行全部库测试及模糊测试种子。平台的回归测试另见 `test/spike/mqtt`。
- 源码基线按 [ADR-0020](../../docs/adr/0020-mochi-jetstream-puback-verification.md) 选定。未引入上游可执行命令、示例、容器构建、发布流水线以及附带的静态证书和私钥。监听器测试在内存中生成临时证书并使用回环地址的动态端口。Redis 存储测试只使用独立 miniredis 随机端口，退出时关闭本测试的客户端，避免连接或清空已有实例。

## 补丁清单

| 记录 | 变更 | 验证 |
|---|---|---|
| [0136](../../docs/0136-mochi-baseline.md) | 库基线、临时证书及 Redis 测试隔离 | 全部上游库测试、替换规则和密钥扫描 |
| [0137](../../docs/0137-mochi-packet-ids.md) | 入站和出站分表，按方向归还配额与标记完成 | 双向同号、Paho 客户端回执与配额恢复 |
| [0138](../../docs/0138-mochi-pending.md) | 暂存报文写出后保留至确认，原子处理撤回与配额 | 并发撤回、首次发送 DUP、真实客户端手动确认与窗口恢复 |
| [0139](../../docs/0139-mochi-reject-log.md) | 发布钩子的协议拒绝降为 DEBUG 且不记录报文内容 | 预期拒绝、包装原因码、静默忽略与意外错误 |
| [0140](../../docs/0140-mochi-fuzz.md) | 控制报文、属性与变长整数解码的模糊测试及订阅选项检查 | 上游样本、属性边界、截断和长度往返 |
| [0141](../../docs/0141-mochi-length.md) | 校验变长整数四字节上限与完整报文大小（#565） | 合法边界、截断、超长、最大报文与长度模糊测试 |
| [0142](../../docs/0142-mochi-qos-zero.md) | QoS0 不受入站 Receive Maximum 限制（#568、#573） | 占满 QoS2 窗口后分别处理三种 QoS |
| [0143](../../docs/0143-mochi-disconnect-limit.md) | MQTT 5 读循环报告 0x95、0x8D 并限制所有服务端断开写入时间 | 管道报文、读写超时、写锁阻塞、监听器关闭、接管与存储时间 |
| [0144](../../docs/0144-mochi-v3-close.md) | MQTT 3.1.1 服务端直接关连接，保留原错误 | ACL、接管、正常断开、异步写出同步和两版接收窗口耗尽最终字节 |
| [0145](../../docs/0145-mochi-direct.md) | 按连接投递，来源仅在本地钩子传递，失败不暂存 | 按目标投递、ACL、订阅合并、并发、队列满与在途隔离 |

## 维护

由仓库所有者每月按 DEP-43 比对上游 `main`、`release/2.8.0` 和安全公告，记录分诊结论。对安全问题按 SEC-91 处理。每个补丁独立记录并提供回归测试，评估向上游反馈。上游正式版具备等效修复后，重新评估是否需要保留 fork。Go 的更新查询无法替代对本地 fork 的跟踪。

| 日期 | 依据 | 结论 |
|---|---|---|
| 2026-12-24 | ADR-0020 于 2026-12-19 登记的基线评审与 connector 设计第 16.3 节 | 采用 v2.7.9，按设计维护独立补丁；Keep Alive 上限由接入适配层控制 |
