package biz

import (
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/principal"
)

// Identity 为用户访问令牌验签后的只读身份。ClientID 指登录 sid，与推送连接 ID 独立。
type Identity struct {
	Principal                  *principal.Principal
	TenantID, UserID, ClientID uuid.UUID
	UserVersion                int64
	Issued, Expire             time.Time
}

func (i Identity) checkVersion() bool {
	return !i.Principal.PlatformAdmin && len(i.Principal.Roles) > 0
}

// WS/SSE 只接受直接登录的 USER，索引与授权主体须指向同一租户、同一用户。
func (i Identity) directUser() bool {
	p := i.Principal
	return p != nil && p.Type == principal.TypeUser && p.HomeTenantID == "" &&
		i.UserID != uuid.Nil() && i.TenantID != uuid.Nil() &&
		p.ID == i.UserID.String() && p.TenantID == i.TenantID.String()
}

func (i Identity) mismatch(fresh Identity) error {
	switch {
	case i.UserID != fresh.UserID:
		return ErrSessionMismatch.WithMetadata("claim", "sub")
	case i.TenantID != fresh.TenantID:
		return ErrSessionMismatch.WithMetadata("claim", "tid")
	case i.ClientID != fresh.ClientID:
		return ErrSessionMismatch.WithMetadata("claim", "sid")
	default:
		return nil
	}
}

// ScopeSnapshot 作为待解析队列的分组键。部门按 UUID 排序，Self 范围同时带操作人。
type ScopeSnapshot struct {
	Scope       principal.DataScope
	Creator     string
	departments string
}

// Departments 返回设备目录需要的原始根部门，不在 push 展开子树。
func (s ScopeSnapshot) Departments() []string {
	if s.departments == "" {
		return nil
	}
	return strings.Split(s.departments, ",")
}

func (i Identity) scope() ScopeSnapshot {
	p := i.Principal
	if p.PlatformAdmin {
		return ScopeSnapshot{Scope: principal.ScopeAll}
	}
	s := ScopeSnapshot{Scope: p.DataScope}
	switch s.Scope {
	case principal.ScopeSelf:
		s.Creator = "user:" + p.ID
	case principal.ScopeOrgAndBelow, principal.ScopeOrg, principal.ScopeCustom:
		ids := slices.Clone(p.OrgIDs)
		slices.Sort(ids)
		s.departments = strings.Join(slices.Compact(ids), ",")
	case principal.ScopeAll, principal.ScopeUnspecified:
	default:
		s.Scope = principal.ScopeUnspecified
	}
	return s
}

// TaskKind 是一个已注册的任务类别位。
type TaskKind uint8

// 在同一租户内逐类核对权限，任务创建者过滤独立进行。
const (
	Import TaskKind = 1 << iota
	Export
	Replay
	DataExport
	AlarmExport
	RuleRecompute
	RulePublish
)

const (
	propertyCode = "data:property:read"
	statusCode   = "data:statusLog:read"
	commandCode  = "command:command:read"
	importCode   = "device:deviceImportTask:read"
	exportCode   = "device:deviceExportTask:read"
	replayCode   = "data:dlqReplayTask:read"
	alarmCode    = "alarm:alarm:read"
	securityCode = "alarm:security:read"
)

type taskRule struct {
	kind                                       TaskKind
	service, operation, collection, permission string
}

// 服务、种类、集合和权限必须来自同一条登记，避免用导出权限读取规则发布任务。
func taskRules() [7]taskRule {
	return [...]taskRule{
		{Import, "device", "import", "deviceImportTasks", importCode},
		{Export, "device", "export", "deviceExportTasks", exportCode},
		{Replay, "data", "dlq_replay", "dlqReplayTasks", replayCode},
		{DataExport, "data", "export", "dataExportTasks", "data:dataExportTask:read"},
		{AlarmExport, "alarm", "export", "alarmExportTasks", "alarm:alarmExportTask:read"},
		{RuleRecompute, "rule", "recompute", "ruleRecomputeTasks", "rule:recomputeTask:read"},
		{RulePublish, "rule", "publish", "rulePublishTasks", "rule:publishTask:read"},
	}
}

// LookupTask 对登记的服务和任务种类进行精确匹配。
func LookupTask(service, kind string) TaskKind {
	for _, rule := range taskRules() {
		if rule.service == service && rule.operation == kind {
			return rule.kind
		}
	}
	return 0
}

// Collection 返回任务种类对应的唯一资源集合名。
func (k TaskKind) Collection() string {
	for _, rule := range taskRules() {
		if rule.kind == k {
			return rule.collection
		}
	}
	return ""
}

// OwnerOnly 标记只对直接发起任务的登录用户可见的提示（ADR-0052）。
func (k TaskKind) OwnerOnly() bool {
	return k == RulePublish || k == RuleRecompute
}

// PermissionCodes 返回订阅所需的资源读权限，包括平台告警的额外安全权限。
func PermissionCodes() []string {
	rules := taskRules()
	codes := make([]string, 0, 5+len(rules))
	codes = append(codes, propertyCode, statusCode, commandCode, alarmCode, securityCode)
	for _, rule := range rules {
		codes = append(codes, rule.permission)
	}
	return codes
}

type grants struct {
	types Kind
	tasks TaskKind
	owner string
	all   bool
}

func authorized(i Identity, codes map[string]bool) grants {
	if !i.directUser() {
		return grants{}
	}
	p := i.Principal
	may := func(code string) bool { return p.PlatformAdmin || codes[code] }
	g := grants{
		types: Inbox,
		owner: "user:" + p.ID,
		all:   p.PlatformAdmin || p.DataScope == principal.ScopeAll,
	}
	if may(propertyCode) {
		g.types |= Property
	}
	if may(statusCode) {
		g.types |= Status
	}
	if may(commandCode) {
		g.types |= Command
	}
	if may(alarmCode) {
		g.types |= Alarm
		if g.all && may(securityCode) {
			g.types |= PlatformAlarm
		}
	}
	for _, rule := range taskRules() {
		if may(rule.permission) {
			g.tasks |= rule.kind
		}
	}
	if g.tasks != 0 {
		g.types |= Task
	}
	return g
}

func (g grants) mayRead(kind TaskKind, creator string) bool {
	return g.tasks&kind != 0 && (g.owner == creator || g.all && !kind.OwnerOnly())
}
