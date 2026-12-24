package biz

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

//go:generate mockgen -source=script_ports.go -destination=mock/mock_script.go -package=mock

// ScriptRepo 在租户事务内按产品访问脚本。写入前由调用方先锁产品，读取的源码与摘要保持原样，
// 供业务层选择验证或透传（script-runner 须能自行识别损坏的版本）。
type ScriptRepo interface {
	// CurrentVersion 只读取未删除产品的最新脚本版本号，不解码配置。
	CurrentVersion(ctx context.Context, tenantID, productID uuid.UUID) (int64, error)
	// GetDraft 没有行时返回 revision 1 的空草稿。
	GetDraft(ctx context.Context, tenantID, productID uuid.UUID) (*ScriptDraft, error)
	// SaveDraft 以传入 revision 为条件插入或更新，返回 revision 加一后的草稿。
	SaveDraft(ctx context.Context, d *ScriptDraft) (*ScriptDraft, error)
	// GetVersion 按记录 ID 读取版本。
	GetVersion(ctx context.Context, tenantID, productID, id uuid.UUID) (*ScriptVersion, error)
	// GetVersionByNumber 按版本号读取版本。
	GetVersionByNumber(ctx context.Context, tenantID, productID uuid.UUID, version int64) (*ScriptVersion, error)
	// ListVersions 按版本号降序列出版本，省略源码。
	ListVersions(ctx context.Context, tenantID, productID uuid.UUID, q listing.Query) ([]*ScriptVersion, error)
	// InsertVersion 插入不可变的版本，返回带发布时间与操作者的版本。
	InsertVersion(ctx context.Context, v *ScriptVersion) (*ScriptVersion, error)
	// SetScriptVersion 更新产品最新版本号并递增产品 revision。
	SetScriptVersion(ctx context.Context, tenantID, productID uuid.UUID, version int64) (*Product, error)
}

// ScriptRunner 在租户所属的 script-runner 池运行草稿，调用时不得持有产品锁或数据库事务。
type ScriptRunner interface {
	RunDraft(ctx context.Context, d *ScriptDraft, in ScriptInput) (*ScriptResult, error)
}

// ScriptMetrics 是脚本发布用例的指标。
type ScriptMetrics interface {
	ScriptPublished(result string)
	QuotaRejected(quota string)
}
