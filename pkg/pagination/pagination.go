// Package pagination 实现 AIP-158 分页：规范化 page_size / skip / offset，
// 并把游标编码为带 HMAC-SHA256 签名的不透明 page_token（docs/standards/api-design.md §7）。
//
// page_token 的格式为 base64url(版本 ‖ JSON 载荷 ‖ HMAC-SHA256(版本 ‖ JSON 载荷))，载荷包含：
//
//   - offset 或 keyset（键集游标，各排序列的取值）；
//   - 查询条件哈希（FilterHash）：条件变化后旧令牌失效，防止把一个查询的游标用于另一个查询。
//
// 令牌被篡改、签名密钥不匹配、版本未知或条件变化时，返回 INVALID_ARGUMENT，metadata 为
// field.page_token（API-50）。
//
// 典型用法（service 层）：
//
//	fh := pagination.FilterHash("devices", tenantID, req.GetFilter(), req.GetOrderBy())
//	pos, err := codec.Resolve(pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken(),
//		Skip: req.GetSkip()}, fh)
//	rows, err := repo.List(ctx, filter, pos.Offset, pos.FetchSize())   // 多取 1 条判断是否还有下一页
//	next, err := codec.NextOffset(pos, len(rows), fh)
//	rows = pagination.Trim(pos, rows)
//
// 管理列表的 offset 分页可直接使用 Pager：Resolve 计算条件摘要并解析位置，Page.Listing 给出仓储的
// listing.Page，Finish 截断多取的一条并签发下一页令牌。
package pagination

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 分页约束（API-50～API-52、PG-40）。
const (
	// DefaultPageSize 为 page_size 为 0 时的默认值。
	DefaultPageSize int32 = 20
	// MaxPageSize 为 page_size 上限，超过时按上限处理。
	MaxPageSize int32 = 500
	// MaxSkip 为 skip 上限。
	MaxSkip int32 = 10000
	// DefaultMaxOffset 为 offset 分页允许的最大偏移，超过后要求调用方缩小过滤范围或改用键集游标（PG-40）。
	DefaultMaxOffset int64 = 10000
	// MinKeyBytes 为签名密钥的最小长度。
	MinKeyBytes = 32
	// maxTokenLen 为可接受的 page_token 最大长度，超长输入直接拒绝。
	maxTokenLen = 4096
	// tokenVersion 为当前令牌格式版本。
	tokenVersion byte = 1
)

// 字段违规的 metadata 键（与 grpcx.FieldViolationPrefix 约定一致）。
const (
	fieldPageToken = "field.page_token"
	fieldPageSize  = "field.page_size"
	fieldSkip      = "field.skip"
)

// ErrInvalidPageToken 表示 page_token 无效：格式错误、被篡改、版本未知或与当前查询条件不匹配。
var ErrInvalidPageToken = errorx.InvalidArgument(errorx.ReasonInvalidArgument, "page_token 无效").
	WithMetadata(fieldPageToken, "page_token 无效或与当前查询条件不匹配，请从第一页重新查询")

// NormalizePageSize 规范化 page_size：0 取默认值 20，超过 500 按 500 处理，负数返回 INVALID_ARGUMENT。
func NormalizePageSize(size int32) (int32, error) {
	return normalizePageSize(size, DefaultPageSize, MaxPageSize)
}

// normalizePageSize 规范化 page_size：0 取 def，超过 limit 按 limit 处理，负数返回 INVALID_ARGUMENT。
func normalizePageSize(size, def, limit int32) (int32, error) {
	switch {
	case size < 0:
		return 0, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "page_size 不能为负").
			WithMetadata(fieldPageSize, "必须大于等于 0")
	case size == 0:
		return def, nil
	case size > limit:
		return limit, nil
	default:
		return size, nil
	}
}

// ValidateSkip 校验 skip 取值 0～10000（API-52）。
func ValidateSkip(skip int32) error {
	if skip < 0 || skip > MaxSkip {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "skip 超出范围").
			WithMetadata(fieldSkip, fmt.Sprintf("取值 0～%d", MaxSkip))
	}
	return nil
}

// FilterHash 计算查询条件摘要：对各部分做长度前缀编码后取 SHA-256 的前 16 字节（base64url）。
// parts 应包含资源类型、租户、过滤表达式、排序等全部影响结果集的条件。
func FilterHash(parts ...string) string {
	h := sha256.New()
	var n [8]byte
	for _, p := range parts {
		binary.BigEndian.PutUint64(n[:], uint64(len(p)))
		h.Write(n[:])
		h.Write([]byte(p))
	}
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil)[:16])
}

// Token 是 page_token 的内容。
type Token struct {
	// Offset 为 offset 分页的起始偏移。
	Offset int64 `json:"o,omitempty"`
	// Keyset 为键集游标：上一页最后一行各排序列的取值（按排序列顺序，调用方负责编码，如 RFC 3339 时间、UUID）。
	Keyset []string `json:"k,omitempty"`
	// Filter 为查询条件摘要（FilterHash），由 Codec 写入与校验。
	Filter string `json:"f"`
}

// Request 是 List 请求中的分页参数。
type Request struct {
	PageSize  int32
	PageToken string
	Skip      int32
}

// Position 是解析后的分页位置。
type Position struct {
	// PageSize 为规范化后的页大小。
	PageSize int32
	// Offset 为本页起始偏移（offset 分页；键集游标模式下为游标之后再跳过的条数）。
	Offset int64
	// Keyset 为键集游标，为空表示从头开始。
	Keyset []string
}

// FetchSize 返回查询应取的条数：PageSize + 1，多出的 1 条用于判断是否还有下一页。
func (p Position) FetchSize() int32 { return p.PageSize + 1 }

// HasMore 判断按 FetchSize 查询返回 fetched 条时是否还有下一页。
func (p Position) HasMore(fetched int) bool { return fetched > int(p.PageSize) }

// Trim 去掉为判断下一页而多取的记录。
func Trim[T any](p Position, rows []T) []T {
	if len(rows) > int(p.PageSize) {
		return rows[:p.PageSize]
	}
	return rows
}

// Codec 负责 page_token 的签名、校验与分页位置解析，并发安全。
type Codec struct {
	keys        [][]byte
	maxOffset   int64
	defaultSize int32
	maxSize     int32
}

// Option 定制 Codec。
type Option func(*Codec)

// WithMaxOffset 覆盖最大偏移（默认 10000）。
func WithMaxOffset(n int64) Option { return func(c *Codec) { c.maxOffset = n } }

// WithPageSizeLimits 覆盖 Resolve 规范化 page_size 时的默认值与上限（默认 20 / 500，管理列表）：page_size 为 0
// 取 def，超过 limit 按 limit 处理。用于页大小约定不同的接口（如设备目标解析的 1000 / 1000），这类接口用同一签名
// 密钥另建 Codec；def 必须大于 0，limit 不得小于 def。
func WithPageSizeLimits(def, limit int32) Option {
	return func(c *Codec) { c.defaultSize, c.maxSize = def, limit }
}

// WithPreviousKeys 附加轮换前的旧密钥：只用于校验，签名始终使用当前密钥。
func WithPreviousKeys(keys ...[]byte) Option {
	return func(c *Codec) {
		for _, k := range keys {
			c.keys = append(c.keys, bytes.Clone(k))
		}
	}
}

// NewCodec 创建 Codec。key 为当前签名密钥（至少 32 字节，经 *_FILE 注入，生产环境禁止使用默认值）。
func NewCodec(key []byte, opts ...Option) (*Codec, error) {
	c := &Codec{
		keys: [][]byte{bytes.Clone(key)}, maxOffset: DefaultMaxOffset,
		defaultSize: DefaultPageSize, maxSize: MaxPageSize,
	}
	for _, o := range opts {
		o(c)
	}
	for i, k := range c.keys {
		if len(k) < MinKeyBytes {
			return nil, fmt.Errorf("pagination: 第 %d 个签名密钥长度不足 %d 字节", i, MinKeyBytes)
		}
	}
	if c.maxOffset <= 0 {
		return nil, errors.New("pagination: max_offset 必须大于 0")
	}
	if c.defaultSize <= 0 || c.maxSize < c.defaultSize {
		return nil, fmt.Errorf("pagination: 页大小默认值 %d 必须大于 0 且不大于上限 %d", c.defaultSize, c.maxSize)
	}
	return c, nil
}

// Encode 把 t 编码为 page_token，filterHash 写入载荷。
func (c *Codec) Encode(t Token, filterHash string) (string, error) {
	if t.Offset < 0 {
		return "", errors.New("pagination: offset 不能为负")
	}
	t.Filter = filterHash
	payload, err := json.Marshal(t)
	if err != nil {
		return "", fmt.Errorf("pagination: 编码 page_token: %w", err)
	}
	msg := append([]byte{tokenVersion}, payload...)
	return base64.RawURLEncoding.EncodeToString(append(msg, sign(c.keys[0], msg)...)), nil
}

// Decode 校验并解析 page_token；签名不匹配、格式或版本非法、条件摘要与 filterHash 不一致时返回 ErrInvalidPageToken。
func (c *Codec) Decode(token, filterHash string) (Token, error) {
	if len(token) > maxTokenLen {
		return Token{}, ErrInvalidPageToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(raw) < 1+sha256.Size {
		return Token{}, ErrInvalidPageToken
	}
	msg, mac := raw[:len(raw)-sha256.Size], raw[len(raw)-sha256.Size:]
	if !c.verify(msg, mac) || msg[0] != tokenVersion {
		return Token{}, ErrInvalidPageToken
	}
	var t Token
	if err := json.Unmarshal(msg[1:], &t); err != nil || t.Offset < 0 {
		return Token{}, ErrInvalidPageToken
	}
	if !hmac.Equal([]byte(t.Filter), []byte(filterHash)) {
		return Token{}, ErrInvalidPageToken
	}
	return t, nil
}

// Resolve 规范化分页参数并解析 page_token，返回本页位置。page_size 按 Codec 的默认值与上限规范化
// （WithPageSizeLimits，默认 20 / 500）；skip 在令牌位置之后继续跳过（AIP-158）。
func (c *Codec) Resolve(req Request, filterHash string) (Position, error) {
	size, err := normalizePageSize(req.PageSize, c.defaultSize, c.maxSize)
	if err != nil {
		return Position{}, err
	}
	if err := ValidateSkip(req.Skip); err != nil {
		return Position{}, err
	}
	pos := Position{PageSize: size}
	if req.PageToken != "" {
		t, err := c.Decode(req.PageToken, filterHash)
		if err != nil {
			return Position{}, err
		}
		pos.Offset, pos.Keyset = t.Offset, t.Keyset
	}
	// 令牌自身的偏移已超限（如 max_offset 调小后的旧令牌）归因于 page_token，否则归因于 skip。
	if pos.Offset > c.maxOffset {
		return Position{}, c.offsetTooDeep(fieldPageToken)
	}
	pos.Offset += int64(req.Skip)
	if pos.Offset > c.maxOffset {
		return Position{}, c.offsetTooDeep(fieldSkip)
	}
	return pos, nil
}

// offsetTooDeep 返回偏移超过 max_offset 的 INVALID_ARGUMENT 错误，field 为导致超限的请求字段。
func (c *Codec) offsetTooDeep(field string) error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "分页偏移过深").
		WithMetadata(field, fmt.Sprintf("偏移超过 %d，请增加过滤条件缩小范围", c.maxOffset))
}

// NextOffset 生成 offset 分页的下一页令牌：fetched 为按 FetchSize 查询实际返回的条数，
// 没有更多数据时返回空串（API-51）。
//
// 还有数据但下一页的偏移将超过 max_offset 时返回 INVALID_ARGUMENT（metadata 为 field.page_token），
// 而不是签发一个必然被 Resolve 拒绝的令牌，也不返回空令牌冒充「已到末页」。调用方直接返回该错误，
// 客户端据此增加过滤条件缩小结果集；需要遍历全量数据的接口应改用键集游标（NextKeyset）。
func (c *Codec) NextOffset(pos Position, fetched int, filterHash string) (string, error) {
	if !pos.HasMore(fetched) {
		return "", nil
	}
	next := pos.Offset + int64(pos.PageSize)
	if next > c.maxOffset {
		return "", c.offsetTooDeep(fieldPageToken)
	}
	return c.Encode(Token{Offset: next}, filterHash)
}

// NextKeyset 生成键集游标的下一页令牌：hasMore 为 false 时返回空串；last 为本页最后一行的排序列取值。
func (c *Codec) NextKeyset(hasMore bool, last []string, filterHash string) (string, error) {
	if !hasMore {
		return "", nil
	}
	if len(last) == 0 {
		return "", errors.New("pagination: 键集游标不能为空")
	}
	return c.Encode(Token{Keyset: last}, filterHash)
}

// verify 用全部密钥（当前与轮换前）做常量时间校验。
func (c *Codec) verify(msg, mac []byte) bool {
	ok := false
	for _, k := range c.keys {
		if hmac.Equal(sign(k, msg), mac) {
			ok = true
		}
	}
	return ok
}

func sign(key, msg []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(msg)
	return m.Sum(nil)
}
