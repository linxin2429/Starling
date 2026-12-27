// Package lro 实现服务内长任务（ADR-0036）：任务行存放在服务库的任务表中，每一步对应 TASKS 流上的一条
// iot.event.v1.TaskStep 消息；步骤在一个事务内完成业务写入、推进检查点，并经 outbox 写入下一步的消息，
// 崩溃与重投都由步骤号去重，不需要 inbox。
//
// 服务的接入方式：
//
//   - 迁移：Migration(version, "<svc>_task", Roles{Platform: "<svc>_platform"}) 登记为 goose Go 迁移，建表、索引、
//     RLS 与只授予 SELECT 的平台策略；
//   - Store：NewStore(table, outboxWriter, StoreOptions{Service, OnTerminal, AfterTerminal})，在业务事务中
//     Create（同事务写入 step 0 的消息）、Get、RequestCancel（提交后调用 Committed）；任务列表由服务的 data 层
//     按任务表固定的列直接查询；
//   - 执行：为每种任务实现 Step（事务外的 Prepare 与事务内的 Apply）与可选的收尾步骤，
//     NewRunner(conn, store, NewTransactor(pool), RunnerOptions{...}) 作为 app.Component 运行
//     （durable <svc>-task-<kind>，kind 中的下划线换成连字符）；
//   - 清理：NewCleaner(store, NewPlatformLister(platformPool), NewTransactor(pool), CleanerOptions{...})
//     作为 leader 组件运行（task-cleanup.<svc>）。
//
// 实时推送：设置 StoreOptions.Publisher 与 Collections 后，仅在状态或进度变化的事务提交后，经
// rt.{tenant}.task 发布 TaskUpdate（至多一次）。推送失败只增加 iot_lro_push_errors_total，客户端可读任务资源补齐。
//
// 终态钩子：任务经任何路径进入终态（步骤结果、排队中取消、永久错误、最后一次投递失败、清理置失败）时，在同一事务内
// 调用 OnTerminal，事务提交后调用 AfterTerminal（回滚时不调用）。指标为 iot_lro_*。
package lro
