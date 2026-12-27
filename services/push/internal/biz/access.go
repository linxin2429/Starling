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
)

// LookupTask 对登记的服务和任务种类进行精确匹配。
func LookupTask(service, kind string) TaskKind {
	switch {
	case service == "device" && kind == "import":
		return Import
	case service == "device" && kind == "export":
		return Export
	case service == "data" && kind == "dlq_replay":
		return Replay
	default:
		return 0
	}
}

const (
	propertyCode = "data:property:read"
	statusCode   = "data:statusLog:read"
	commandCode  = "command:command:read"
	importCode   = "device:deviceImportTask:read"
	exportCode   = "device:deviceExportTask:read"
	replayCode   = "data:dlqReplayTask:read"
)

// PermissionCodes 返回资源所属服务公开读接口的权限码。
func PermissionCodes() []string {
	return []string{propertyCode, statusCode, commandCode, importCode, exportCode, replayCode}
}

type grants struct {
	types Kind
	tasks TaskKind
	owner string
}

func authorized(i Identity, codes map[string]bool) grants {
	p := i.Principal
	may := func(code string) bool { return p.PlatformAdmin || codes[code] }
	var g grants
	if may(propertyCode) {
		g.types |= Property
	}
	if may(statusCode) {
		g.types |= Status
	}
	if may(commandCode) {
		g.types |= Command
	}
	if may(importCode) {
		g.tasks |= Import
	}
	if may(exportCode) {
		g.tasks |= Export
	}
	if may(replayCode) {
		g.tasks |= Replay
	}
	if g.tasks != 0 {
		g.types |= Task
	}
	if !p.PlatformAdmin && p.DataScope != principal.ScopeAll {
		g.owner = "user:" + p.ID
	}
	return g
}

func (g grants) mayRead(kind TaskKind, creator string) bool {
	return g.tasks&kind != 0 && (g.owner == "" || g.owner == creator)
}
