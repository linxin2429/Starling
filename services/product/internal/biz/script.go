package biz

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// 解析脚本的资源类型与脚本发布独有的指标标签。
const (
	ScriptDraftResourceType   = "product.iot/ScriptDraft"
	ScriptVersionResourceType = "product.iot/ScriptVersion"
	PublishResultUnavailable  = "unavailable"
)

// ScriptDraftResourceName 返回产品的解析脚本草稿名。
func ScriptDraftResourceName(productID uuid.UUID) string {
	return ProductResourceName(productID) + "/scriptDraft"
}

// ScriptVersionResourceName 返回单个已发布脚本的资源名。
func ScriptVersionResourceName(productID, versionID uuid.UUID) string {
	return ProductResourceName(productID) + "/scriptVersions/" + versionID.String()
}

// ScriptFunction 是脚本入口，取值与北向和 script-runner 契约相同。
type ScriptFunction int32

// 脚本入口按契约顺序排列，版本按这个顺序返回已实现的入口。
const (
	ScriptRawToProtocol    ScriptFunction = 1
	ScriptProtocolToRaw    ScriptFunction = 2
	ScriptTransformPayload ScriptFunction = 3
)

// String 返回脚本中的入口名。
func (f ScriptFunction) String() string {
	switch f {
	case ScriptRawToProtocol:
		return "rawDataToProtocol"
	case ScriptProtocolToRaw:
		return "protocolToRawData"
	case ScriptTransformPayload:
		return "transformPayload"
	default:
		return ""
	}
}

// ScriptDraft 是产品的脚本草稿。首次保存前使用 revision 1、空源码及其摘要。
type ScriptDraft struct {
	TenantID, ProductID   uuid.UUID
	Source, SourceSHA256  string
	BaseVersion, Revision int64
	UpdatedAt             time.Time
	Changed               bool
}

// ScriptVersion 是产品的不可变脚本版本。列表与发布响应省略源码。
type ScriptVersion struct {
	ID, TenantID, ProductID           uuid.UUID
	Version                           int64
	Source, SourceSHA256, Description string
	Functions                         []ScriptFunction
	CreatedAt                         time.Time
	CreatedBy                         string
}

// ScriptDigest 返回原始 UTF-8 源码的 SHA-256，保留字节序列（含换行）。
func ScriptDigest(source string) string {
	sum := sha256.Sum256([]byte(source))
	return hex.EncodeToString(sum[:])
}

// ErrScriptDigestMismatch 是日志边界识别脚本存储损坏的标记，不携带源码。
var ErrScriptDigestMismatch = errors.New("脚本源码与摘要不符")

// VerifySource 在向调用者返回、运行或复制草稿前校验已存储的摘要。
func (d *ScriptDraft) VerifySource() error {
	if ScriptDigest(d.Source) != d.SourceSHA256 {
		return CorruptedProduct(d.ProductID, "解析脚本草稿摘要不符").WithCause(ErrScriptDigestMismatch).
			WithMetadata("version", strconv.FormatInt(d.BaseVersion, 10))
	}
	return nil
}

func (v *ScriptVersion) verifySource() error {
	if ScriptDigest(v.Source) != v.SourceSHA256 {
		return CorruptedProduct(v.ProductID, "解析脚本版本摘要不符").WithCause(ErrScriptDigestMismatch).
			WithMetadata("version", strconv.FormatInt(v.Version, 10))
	}
	return nil
}

// ScriptInput 是调试调用的输入。源码由用例从保存在服务端的草稿读取。
type ScriptInput struct {
	Function ScriptFunction
	Topic    string
	Data     []byte
}

// ScriptResult 是检查或调试的逐条结果；Outcome 与 ScriptOutput.Status 逐值对应。
type ScriptResult struct {
	Outcome                    int32
	Data                       []byte
	ErrorMessage, SourceSHA256 string
	Duration                   time.Duration
	Functions                  []ScriptFunction
}

// ScriptAudit 是脚本草稿与已发布版本的审计摘要，不含源码。
type ScriptAudit struct {
	SourceSHA256 string
	SourceBytes  int
	Version      int64
	Functions    []ScriptFunction
}

func (d *ScriptDraft) summary() ScriptAudit {
	return ScriptAudit{SourceSHA256: d.SourceSHA256, SourceBytes: len(d.Source), Version: d.BaseVersion}
}

func (v *ScriptVersion) summary() ScriptAudit {
	return ScriptAudit{
		SourceSHA256: v.SourceSHA256, SourceBytes: len(v.Source), Version: v.Version,
		Functions: v.Functions,
	}
}

// ScriptRunAudit 只记录运行的草稿摘要、入口与结果分类。
type ScriptRunAudit struct {
	SourceSHA256 string
	Function     ScriptFunction
	Outcome      int32
}

func functionRequired(p *Product, f ScriptFunction, requiredBy string) error {
	return ErrProductScriptInvalid.WithMetadata("product_id", p.ID.String(), "rule", "function_required",
		"function", f.String(), "required_by", requiredBy)
}
