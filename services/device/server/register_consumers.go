package server

import "github.com/linxin2429/Starling/pkg/app"

// registerConsumers 装配 durable 消费者 device-dom-product 与 device-status（T3 替换本桩：ConsumerSpec 与处理函数，经
// wireCtx.mq 构造 mq.Consumer 并作为组件返回，设计第 6.5、6.6 节）。桩不创建 consumer：没有处理函数时创建 durable
// 会丢消息或把消息送进 DLQ。
func registerConsumers(*wireCtx) ([]app.Component, error) {
	return nil, nil
}
