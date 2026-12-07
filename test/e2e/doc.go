// Package e2e 是端到端测试（TEST-39）：针对 compose 全栈运行，文件带 //go:build e2e，由 make e2e 执行。
//
// 连接参数从 IOT_E2E_ 前缀的环境变量读取（make e2e 由 deploy/compose/.env 生成）；未配置时用例跳过。
// 当前有依赖健康冒烟用例（smoke_test.go）、demo profile 示例服务 obsdemo 的 REST 用例（obsdemo_test.go），以及经 apigw
// 的 iam 与 product REST 用例（iam_test.go、product_test.go，product 的内部接口经 gRPC）；经 apigw 的安全用例在子包
// security。P1 起按设计文档 §11 的场景逐步补充。
// 用例创建编码以 e2e- 开头的独立租户，结束时停用（iam 设计 Q5；P4 起改为经租户注销 saga 清理，TEST-40）。
package e2e
