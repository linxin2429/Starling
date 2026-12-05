// Package security 是经 apigw 的黑盒安全用例（apigw 设计第 16 节「安全用例（黑盒，T6）」）：针对 compose 全栈运行，
// 文件带 //go:build e2e，由 make e2e 执行；连接参数从 IOT_E2E_ 前缀的环境变量读取，未配置时用例跳过。
package security
