// Package device 是 Starling 的 Go 设备 SDK，支持 MQTT 5.0、MQTT 3.1.1 的双向通信。
//
// 每个 Client 对应一台设备。创建后先注册处理函数，再用 Run 建立连接。
// 上报方法可以并发调用，默认等待平台确认和处理结果，WithCompletion 可异步收取结果。
// 待发队列保留在内存中，可跨多次 Run 续发，退出进程前应检查 Pending。
// 对执行不可逆操作的服务，建议用 WithDedupStore 和 dedup.OpenFile 在本地保存执行记录。
// 设备实际应用属性设置后，应显式调用 ReportProperties 上报生效值。
package device
