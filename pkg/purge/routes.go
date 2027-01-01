package purge

import (
	"slices"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
)

type participantRoute struct {
	scope               commonv1.PurgeScope
	name, owner, entity string
	stages              [][]string
}

// 服务与阶段固定，避免因部署配置缺失而跳过某个清理方。
func jobRoute(scope commonv1.PurgeScope) participantRoute {
	switch scope {
	case commonv1.PurgeScope_PURGE_SCOPE_DEVICE_BATCH:
		return participantRoute{scope, "device_batch", "device", "device", [][]string{
			{"device", "data", "command", "alarm", "rule", "pki", "ota"},
		}}
	case commonv1.PurgeScope_PURGE_SCOPE_PRODUCT:
		return participantRoute{scope, "product", "product", "product", [][]string{
			{"device", "data", "command", "pki", "ota"}, {"product"},
		}}
	case commonv1.PurgeScope_PURGE_SCOPE_TENANT:
		return participantRoute{scope, "tenant", "iam", "tenant", [][]string{
			{"product", "pki", "command", "data", "rule", "alarm", "notify", "ota"}, {"device", "scheduler"}, {"iam"},
		}}
	default:
		return participantRoute{}
	}
}

func (r participantRoute) allows(service string) bool {
	return slices.ContainsFunc(r.stages, func(group []string) bool { return slices.Contains(group, service) })
}
