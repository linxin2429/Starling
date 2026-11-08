// Package e2e 是端到端测试（TEST-39）：针对 compose 全栈运行，文件带 //go:build e2e，由 make e2e 执行。
//
// 连接参数从 IOT_E2E_ 前缀的环境变量读取（make e2e 由 deploy/compose/.env 生成）；未配置时用例跳过。
// 当前有依赖健康冒烟用例（smoke_test.go）与 demo profile 示例服务 obsdemo 的 REST 用例（obsdemo_test.go）；
// P1 起按设计文档 §11 的场景逐步补充，
// 每次运行创建独立租户并在结束时经租户注销 saga 清理（TEST-40）。
package e2e
