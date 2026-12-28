package service

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// 页尾可能是一条不可见记录，签名之外再对复合游标加密，避免暴露未授权 ID。
type archivePager struct {
	codec *pagination.Codec
	keys  []cipher.AEAD
}

func newArchivePager(o QueryOptions) (*archivePager, error) {
	p, err := pagination.NewPager(o.Key, o.PreviousKey, pagination.WithPageSizeLimits(50, 100))
	if err != nil {
		return nil, err
	}
	pager := &archivePager{codec: p.Codec()}
	for _, key := range []string{o.Key, o.PreviousKey} {
		if key == "" {
			continue
		}
		k, err := hkdf.Key(sha256.New, []byte(key), nil, "data/archive/cursor/v1", 32)
		if err != nil {
			return nil, fmt.Errorf("派生游标密钥: %w", err)
		}
		block, err := aes.NewCipher(k)
		if err != nil {
			return nil, fmt.Errorf("初始化归档加密: %w", err)
		}
		c, err := cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, fmt.Errorf("初始化游标加密: %w", err)
		}
		pager.keys = append(pager.keys, c)
	}
	return pager, nil
}

func archiveHash(r *datav1.ListRuleExecutionRecordsRequest) string {
	s := r.GetScope()
	parts := make([]string, 0, 13+len(s.GetDepartmentIds()))
	parts = append(parts,
		"data", "archive", r.GetTenantId(), r.GetRuleId(), r.GetInputMid(), r.GetRootMid(), r.GetExecutionId(),
		r.GetVersionId(), r.GetStartTime().AsTime().Format(time.RFC3339Nano),
		r.GetEndTime().AsTime().Format(time.RFC3339Nano),
		s.GetDataScope().String(), s.GetCreator(), strconv.FormatInt(r.GetExpectedOrgTreeVersion(), 10),
	)
	return pagination.FilterHash(append(parts, s.GetDepartmentIds()...)...)
}

func (p *archivePager) next(c query.Cursor, hash string) (string, error) {
	if c.TS.IsZero() {
		return "", nil
	}
	plain := strconv.FormatInt(c.TS.UnixMilli(), 10) + "/" + c.MID.String()
	sealed := p.keys[0].Seal(nil, nil, []byte(plain), []byte(hash)) //nolint:gosec // GCM 自行生成随机 nonce。
	return p.codec.NextKeyset(true, []string{base64.RawURLEncoding.EncodeToString(sealed)}, hash)
}

func (p *archivePager) resolve(r *datav1.ListRuleExecutionRecordsRequest, hash string) (query.Page, error) {
	pos, err := p.codec.Resolve(pagination.Request{PageSize: r.GetPageSize(), PageToken: r.GetPageToken()}, hash)
	if err != nil {
		return query.Page{}, err
	}
	page := queryPage{compound: true, Page: query.Page{
		Limit: int(pos.PageSize),
		Range: query.Range{Start: r.GetStartTime().AsTime(), End: r.GetEndTime().AsTime()},
	}}
	if r.GetPageToken() == "" {
		return page.Page, nil
	}
	if len(pos.Keyset) != 1 || pos.Offset != 0 {
		return query.Page{}, pagination.ErrInvalidPageToken
	}
	data, err := base64.RawURLEncoding.DecodeString(pos.Keyset[0])
	if err != nil {
		return query.Page{}, pagination.ErrInvalidPageToken
	}
	for _, k := range p.keys {
		plain, err := k.Open(nil, nil, data, []byte(hash))
		if err != nil {
			continue
		}
		pos.Keyset = strings.Split(string(plain), "/")
		err = page.cursor(pos)
		return page.Page, err
	}
	return query.Page{}, pagination.ErrInvalidPageToken
}
