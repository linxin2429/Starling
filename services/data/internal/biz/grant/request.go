package grant

import (
	"crypto/sha256"
	"encoding/json/v2"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Request 绑定服务端方法、授权主体和本次规范业务输入，不把后端自动生成的执行字段纳入参数摘要。
type Request struct {
	TenantID, ID    uuid.UUID
	Method, Creator string
	Digest          [32]byte
}

// NewRequest 只用于已通过本次权限复核的写操作。
func NewRequest(g Snapshot, method string, id uuid.UUID, params any) (Request, error) {
	if id != uuid.Nil && (id.Version() != 4 || id.Variant() != uuid.RFC4122) {
		return Request{}, errorx.InvalidField("request_id", "需要 UUIDv4")
	}
	b, err := json.Marshal(params, json.Deterministic(true))
	if err != nil {
		return Request{}, errorx.InvalidField("request_id", "请求摘要无效")
	}
	return Request{TenantID: g.TenantID, ID: id, Method: method, Creator: g.Creator(), Digest: sha256.Sum256(b)}, nil
}
