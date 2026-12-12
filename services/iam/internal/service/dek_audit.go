package service

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// RegisterDEKAudit 注册 iam dek rewrap 审计的值编码。DEK 维护结果没有对应的 API 资源，以 JSON 对象（google.protobuf.Struct）
// 表示，字段名为 lower_snake_case，与其他审计值一致；结果不含敏感数据。
func RegisterDEKAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.DEKRewrapResult) (proto.Message, error) { return dekRewrapResultToStruct(v), nil })
}

// dekRewrapResultToStruct 把 DEK 维护结果转换为审计值；kek_version 为 0（未读取到）与 error 为空时省略。
func dekRewrapResultToStruct(v *biz.DEKRewrapResult) *structpb.Struct {
	fields := map[string]*structpb.Value{
		"rewrapped":       structpb.NewNumberValue(float64(v.Rewrapped)),
		"orphans_deleted": structpb.NewNumberValue(float64(v.OrphansDeleted)),
		"failed":          structpb.NewBoolValue(v.Failed),
	}
	if v.KEKVersion != 0 {
		fields["kek_version"] = structpb.NewNumberValue(float64(v.KEKVersion))
	}
	if v.Error != "" {
		fields["error"] = structpb.NewStringValue(v.Error)
	}
	return &structpb.Struct{Fields: fields}
}
