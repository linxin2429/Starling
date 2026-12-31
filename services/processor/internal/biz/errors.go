package biz

import (
	"errors"
	"fmt"
)

// 端口故障仅用于决定重试和降级，不能带入原始报文或脚本内容。
var (
	// ErrProductUnavailable 表示配置或物模型依赖暂时不可用。
	ErrProductUnavailable = errors.New("processor: 产品服务不可用")
	// ErrProductFailing 表示其他产品回源正常时，这个产品仍连续失败。它也属于依赖不可用。
	ErrProductFailing = fmt.Errorf("%w: 单个产品连续失败", ErrProductUnavailable)
	// ErrProductCorrupted 表示配置或物模型数据损坏。
	ErrProductCorrupted = errors.New("processor: 产品数据损坏")
	// ErrProductNotFound 表示产品不存在。
	ErrProductNotFound = errors.New("processor: 产品不存在")
	// ErrPoolUnavailable 表示脚本池暂时不可用。
	ErrPoolUnavailable = errors.New("processor: 脚本池不可用")
	// ErrTenantOverloaded 表示单个租户的脚本配额不足。
	ErrTenantOverloaded = errors.New("processor: 脚本租户过载")
	// ErrScriptCorrupted 表示脚本调用参数、源码或版本错误。
	ErrScriptCorrupted = errors.New("processor: 脚本数据损坏")
	// ErrEventInvalid 表示派生事件无法编码。
	ErrEventInvalid = errors.New("processor: 事件不合法")
	// ErrEnvelopeInvalid 表示信封身份或结构不匹配。
	ErrEnvelopeInvalid = errors.New("processor: 信封不合法")
	// ErrHandlerPanic 标记单条处理发生 panic，不带设备或脚本的原文。
	ErrHandlerPanic = errors.New("processor: 上行处理发生 panic")
	// ErrProcessing 表示本次未完成，交由消息层按投递次数退避。
	ErrProcessing = errors.New("processor: 上行处理未完成")
)

// Permanent 按契约区分需要送入死信流的错误。
func Permanent(err error) bool {
	return errors.Is(err, ErrProductCorrupted) || errors.Is(err, ErrScriptCorrupted) ||
		errors.Is(err, ErrEventInvalid) || errors.Is(err, ErrEnvelopeInvalid)
}
