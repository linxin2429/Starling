package subscription

// Gate 将租户的内部准入与向外部 APP 写出数据的许可分开。未配置时不允许新动作。
type Gate struct {
	Internal, External func(tenant string) bool
}

// Publish 判断是否允许该租户创建新发布意图或向内部流发送新消息。
func (g Gate) Publish(tenant string) bool {
	return tenant != "" && g.Internal != nil && g.Internal(tenant)
}

// Deliver 判断是否允许对该租户发放新票据、建立会话和向客户发送许可内的数据。
func (g Gate) Deliver(tenant string) bool {
	return g.Publish(tenant) && g.External != nil && g.External(tenant)
}

func (g Gate) manage(c *Command) bool {
	switch c.Method {
	case "disable", "pause", "delete_group", "delete_subscription":
		return true
	default:
		return g.Publish(c.Key.Tenant)
	}
}

func (g Gate) access(c *Command) bool {
	switch c.Method {
	case "stats", "ack", "nack":
		return true
	default:
		return g.Deliver(c.Key.Tenant)
	}
}
