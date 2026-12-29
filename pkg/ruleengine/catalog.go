package ruleengine

import (
	"cmp"
	"slices"
)

// 图格式与组件版本独立演进。两种图当前均使用同一版组件。
const componentVersion = 1

// Component 给出组件版本、静态出口与发布约束。每次列举返回独立副本。
type Component struct {
	Kind, Description                    string
	Version                              int
	Exits, Permissions                   []string
	Stateful, Effect, Fixture, Available bool
	Reason                               string
}

type capability struct {
	kind               ActionKind
	detail, permission string
}

func effects() []capability {
	return []capability{
		{SetProperty, "向固定设备或当前设备设置模型属性，参数须与设备输入契约相符", "command:property:set"},
		{InvokeService, "以声明的输入调用已授权服务方法", "command:service:invoke"},
		{PublishTopic, "向已授权的固定 Topic 发布投影", "command:message:send"},
		{M2M, "映射至另一设备的固定目标和输入", "command:message:send"},
		{Notify, "通过已授权通知路由的固定修订请求通知", "notify:route:use"},
		{Signal, "向同租户场景型告警策略提交激活或恢复信号", "alarm:alarmPolicy:read"},
		{ManagedSignal, "仅托管策略可用，策略身份由宿主注入", "alarm:alarmPolicy:publish"},
		{Delay, "从前驱完成时刻开始计时，等待时长与后续处理合计不超过 24 小时", ""},
		{CallScene, "调用指定规则、绑定及已发布版本的子场景", "rule:rule:run"},
		{EnableScene, "启用固定修订的场景", "rule:rule:enable"},
		{DisableScene, "停用固定修订的场景", "rule:rule:disable"},
		{Sink, "向已授权转发目标的固定修订交付声明的字段", "rule:sink:use"},
		{Subscription, "向已授权订阅的固定修订交付声明的字段", "rule:subscription:use"},
		{Script, "按脚本摘要和显式输入输出异步转换，试跑仅使用固定结果夹具", "rule:rule:testScript"},
	}
}

func (caps Capabilities) allows(kind ActionKind) bool {
	if kind == ManagedSignal && !caps.Managed || caps.Enabled != nil && !caps.Enabled[kind] {
		return false
	}
	return slices.ContainsFunc(effects(), func(e capability) bool { return e.kind == kind })
}

// Components 由编译器同一白名单按能力形成目录，调用者仍需对实际资源重新授权。
func Components(caps Capabilities) []Component {
	base := []Component{
		{
			Kind: "BRANCH", Description: "FIRST 或 ALL，按声明顺序求值，仅当条件全部为假时进入缺省出口",
			Exits: []string{"cases", "otherwise"}, Available: true,
		},
		{Kind: "FORK", Description: "并行执行 2 至 8 个独立分支，须声明配对汇合点", Exits: []string{"paths"}, Available: true},
		{
			Kind: "JOIN", Description: "按 ALL_SUCCESS 或 EACH 收齐选中分支，超时保留未定状态",
			Exits: []string{"next", "onFailure"}, Stateful: true, Available: true,
		},
		{
			Kind: "MAP", Description: "将有类型的常量、字段或受限表达式写入本节点独有的输出",
			Exits: []string{"next"}, Available: true,
		},
		{
			Kind: "WINDOW", Description: "一个有序状态算子，按对象独立保存证据。时长精确到毫秒，最长七天",
			Exits: []string{"onEnter", "onExit"}, Stateful: true, Available: true,
		},
		{Kind: "STOP", Description: "终止当前路径，携带非敏感原因", Available: true},
	}
	out := slices.Grow(base, len(effects()))
	for _, e := range effects() {
		c := Component{
			Kind: string(e.kind), Description: e.detail, Available: caps.allows(e.kind), Effect: true,
			Exits: []string{"next", "onFailure"}, Stateful: e.kind == Delay, Fixture: e.kind != Delay,
		}
		if e.kind == Script {
			c.Kind = "TRANSFORM"
		}
		if e.permission != "" {
			c.Permissions = []string{e.permission}
		}
		switch e.kind {
		case Signal:
			c.Permissions = append(c.Permissions, "alarm:alarmPolicy:publish", "device:device:read")
		case SetProperty, InvokeService, PublishTopic, M2M:
			c.Permissions = append(c.Permissions, "device:device:read", "product:thingModel:read")
		case CallScene, EnableScene, DisableScene:
			c.Permissions = append(c.Permissions, "rule:rule:read")
		default:
		}
		if !c.Available {
			c.Reason = "ACTION_FORBIDDEN"
		}
		out = append(out, c)
	}
	for i := range out {
		out[i].Version = componentVersion
	}
	slices.SortFunc(out, func(a, b Component) int { return cmp.Compare(a.Kind, b.Kind) })
	return out
}
