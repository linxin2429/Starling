package server

import "github.com/dengxinlin/iot-platform/pkg/app"

// registerAudit 装配审计：AuditService 查询（registerAuditQuery）与 iam-audit 消费者组件（newAuditConsumer，所有副本
// 共同消费 AUDIT 流，不需要 leader）。
func registerAudit(w *wireCtx) ([]app.Component, error) {
	registerAuditQuery(w)
	c, err := newAuditConsumer(w)
	if err != nil {
		return nil, err
	}
	return []app.Component{c}, nil
}
