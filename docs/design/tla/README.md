# Starling 存量设计的 TLA+ 验证索引

先看[22 条原始反例的处理结论与实现差距](findings.md)。其中包括不同文档间的冲突、依赖环境的保证和已披露的故障边界。同一处冲突可以有多个触发顺序。**不能把这些路径数当作线上缺陷数。**

## 怎样读结果

- 基线为 `d47c5c01`。以下逐份索引原有 44 份设计目录文档。每个附录列出模型文件、对应章节、参与者、实测状态数、业务性质、反例及不覆盖的条件。总览、共享契约、验收与运行手册引用实际执行这些协议的模型。调研文档提供背景，采用的语义从正式设计验证。
- [0300](../../0300-tla-findings.md) 在原始基线上保留反例与条件对照，并加入修订方案、混跑及撤掉保护的检查。默认配置可能验证提议或基线，以附录列出的场景为准。部分强保证只在限定条件下成立，例如仅一个槽、每批一条输入时的熔断上界。仓库脚本要求 TLC 在反例配置中**确实违反指定性质**。绿色检查表示结果与预期一致，不能证明服务已实现修订。
- 一条链路拆为多个状态机时，每份模型单独穷举。相邻模型的假设及交接点需要一起看。没有把各模块的状态数相加作为端到端覆盖率。实际数据库、时钟、协议栈和部署仍需独立测试。设计阶段尚无实现的部分按契约建模。

## 运行与复现

从仓库根目录执行 `make tla` 检查所有主题。只检查一种协议时运行例如 `make tla SPEC=command`。若需查看某条路径的每一步，替换下面的配置路径，保持模块与配置同目录。

```bash
make tools-tla
(
  set -eu
  cfg=docs/design/tla/command/TimerDispatch.matured.violation.cfg
  dir=${cfg%/*}
  file=${cfg##*/}
  mkdir -p tmp
  work=$(mktemp -d "$PWD/tmp/design-trace.XXXXXXXX")
  trap 'rm -r -- "$work"' EXIT
  java -XX:+UseParallelGC -XX:-UsePerfData -Djava.io.tmpdir="$work" \
    -cp .cache/tools/bin/tla2tools.jar tlc2.TLC -workers 1 -metadir "$work/meta" \
    -config "$cfg" "$dir/${file%%.*}.tla"
)
```

直接调用 TLC 发现不变量反例返回 12，时序反例返回 13。相同性质可以有多条轨迹，动作参数和执行顺序以当次输出为准。解析错误、类型错误、死锁或违反其他性质均不算指定反例。

## 设计与模型对照

### 服务和共享组件

| 原文 | 验证附录与主要检查 |
|---|---|
| [iam](../iam.md) | [身份](registry/README.md) 的登录并发、会话续期与吊销、应用密钥轮换 |
| [apigw](../apigw.md) | [接入](access/README.md) 的吊销纪元、封禁表重建、请求重放 |
| [product](../product.md) | [产品](registry/README.md) 的版本发布、旧缓存回填及删除时间窗 |
| [device](../device.md) | [设备](registry/README.md) 的状态合并与任务收尾，以及[原产品墓碑模型](../device.md#tla-模型)的锁顺序 |
| [pki](../pki.md) | [证书绑定](registry/README.md) 和[后续轮换](edge/README.md) |
| [connector](../connector.md) | [接入](access/README.md) 的会话接管、节点回收、上行提交与设备修订 |
| [Go SDK 与模拟器](../device-sdk.md) | [接入](access/README.md) 的离线队列与去重，[下行窗口](command/README.md) 的设备执行次数 |
| [push](../push.md) | [推送](access/README.md) 的会话、刷新与权限范围 |
| [数据面共享契约](../data-plane.md) | [提交与补发](command/README.md)、[事务与死信](messaging/README.md)、[归档](ingest/README.md) |
| [processor](../processor.md) | [处理器](command/README.md) 的上行提交、熔断与离线防抖 |
| [command](../command.md) | [指令](command/README.md) 的排队、回执、终态、重试与发送窗口 |
| [scheduler](../scheduler.md) | [定时器](command/README.md) 的登记、到期、替换、撤销与投递 |
| [data](../data.md) | [存储](ingest/README.md) 的建表、写入、读取、回放与旧主在途写 |
| [JetStream](../jetstream.md) | [运行](operations/README.md) 的分步放流和 Interest 边界，[消息](messaging/README.md) 的 outbox、inbox 与 DLQ。容量估算需另行实测 |
| [脚本](../script.md) | [隔离执行](rule/README.md) 的输入流水线、硬超时、子进程退出与熔断 |

### P3

| 原文 | 验证附录与主要检查 |
|---|---|
| [阶段总览](../p3.md) | 业务链从[上行](ingest/README.md)到[执行](rule/README.md)、[告警与通知](alarm/README.md)，复用下列协议 |
| [共享契约](../p3-contracts.md) | [事务确认](messaging/README.md)、[来源和处理进度](ingest/README.md)、[读者就绪](operations/README.md) |
| [上行](../p3-ingest.md) | [首次决定与回收](ingest/README.md) 的计划、重组、前缀和窗口完整性 |
| [证据恢复手册](../p3-ingest-recovery.md) | [恢复](ingest/README.md) 的冻结、核准、恢复顺序和旧代请求 |
| [既有服务接入](../p3-integration.md) | [复核与成员关系](ingest/README.md)、[许可时限](operations/README.md) |
| [数据与分析](../p3-data.md) | [计算与归档](ingest/README.md) 的读边界、降采样、核销、导出与重算 |
| [持久等待与调度](../p3-scheduler.md) | [规则调度](rule/README.md) 的持续条件、日历版本、漏发与对账 |
| [规则服务](../rule.md) | [规则](rule/README.md) 的目录切换、决定提交和动作汇合，[来源缺口](../rule.md#105-来源缺口与恢复)后的重新计时与恢复 |
| [统一运行时](../rule-runtime.md) | [规则](rule/README.md) 的等待与动作证据，[读取证明](ingest/README.md) 和[告警样本](alarm/README.md) |
| [转发与订阅](../rule-sink.md) | [转发](rule/README.md) 的投递、熔断、票据和组游标，[签发与写出](operations/README.md) |
| [alarm](../alarm.md) | [告警](alarm/README.md) 的信号、实例、升级与风暴合并 |
| [notify](../notify.md) | [通知](alarm/README.md) 的候选接管、冻结、派发、回证、收件人与公告 |
| [部署与处置](../p3-operations.md) | [放流与许可](operations/README.md)、[授权与恢复](ingest/README.md) |
| [端到端验收](../p3-acceptance.md) | [验收判定](operations/README.md) 的结果分类和证据，业务预期复用上述模型 |
| [RuleGo 调研](../rulego-research.md) | 选型材料。发布与持续条件按[正式运行时](rule/README.md)核对，候选方案不作为现行承诺 |
| [RuleGo 实验](../rulego-experiments.md) | 第三方实验记录，没有另一个待实现的 Starling 协议，实验结果仍以原测量为准 |

### P4

| 原文 | 验证附录与主要检查 |
|---|---|
| [阶段总览](../p4.md) | 复用[设备操作](edge/README.md)、[任务和升级](ota/README.md)、[权限和清理](purge/README.md)的业务链 |
| [跨服务契约](../p4-contracts.md) | [请求与应答](edge/README.md)、[任务交接](ota/README.md)、[熔断分片](operations/README.md)、[混合版本](purge/README.md) |
| [设备凭据](../p4-credentials.md) | [设备](edge/README.md) 的动态注册、租户绑定与证书轮换 |
| [数据面](../p4-dataplane.md) | [设备](edge/README.md) 的请求归属、历史补传与报文重算 |
| [设备数据与文件](../p4-device-ops.md) | [设备](edge/README.md) 的配置发布、影子合并、上传完成与过期 |
| [网关](../p4-gateway.md) | [网关](edge/README.md) 的拓扑、容量、子设备会话与通知 |
| [IAM](../p4-iam.md) | [身份与授权](purge/README.md) 的验证步骤、分权、审计封口与并发重写 |
| [Jobs](../p4-jobs.md) | [执行](ota/README.md) 的放行、取消与结算，[熔断](operations/README.md) 的分片、收尾与恢复轮次 |
| [OTA](../ota.md) | [升级](ota/README.md) 的包额度、模块占用、灰度、回报与分片预约 |
| [配额](../p4-quota.md) | [配额](ota/README.md) 的连接名额、用量、缓存和告警，[配额信号解除](alarm/README.md) |
| [清理与注销](../p4-purge.md) | [清理](purge/README.md) 的分阶段回执、证明、用量释放、写入墓碑和恢复 |
| [部署与运维](../p4-operations.md) | [运维](purge/README.md) 的升级顺序、恢复和审计 |
| [端到端验收](../p4-acceptance.md) | [同版证据与失败率](operations/README.md)、[注销](purge/README.md)、[任务和升级](ota/README.md) |
