package service

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 本文件实现 AuditService 两个 List 方法的键集分页令牌：令牌经 Pager 的 Codec 签名，键集依次为首页解析出的窗口下界、上界与
// 上一页最后一行的 created_at、id（时间为 RFC 3339 纳秒、UTC）；条件摘要包含资源集合名、租户与规范化过滤。
// 翻页沿用令牌中的窗口，不随当前时间漂移。

// logKeysetLen 是日志令牌键集的长度（窗口下界、上界、created_at、id）。
const logKeysetLen = 4

// logPageHash 返回日志列表令牌的条件摘要。
func logPageHash(collection string, tenantID uuid.UUID, canonical []string) string {
	return pagination.FilterHash(append([]string{collection, tenantID.String()}, canonical...)...)
}

// resolveLogPage 规范化 page_size（默认 20、上限 500、负数报错）并解析 page_token：令牌为空时返回 nil 位置（首页）；
// 被篡改、条件不符或格式非法时返回 pagination.ErrInvalidPageToken。
func resolveLogPage(p *pagination.Pager, pageSize int32, token, hash string) (int, *biz.LogPosition, error) {
	pos, err := p.Codec().Resolve(pagination.Request{PageSize: pageSize, PageToken: token}, hash)
	if err != nil {
		return 0, nil, err
	}
	size := int(pos.PageSize)
	if token == "" {
		return size, nil, nil
	}
	if pos.Offset != 0 || len(pos.Keyset) != logKeysetLen {
		return 0, nil, pagination.ErrInvalidPageToken
	}
	var times [3]time.Time
	for i := range times {
		if times[i], err = time.Parse(time.RFC3339Nano, pos.Keyset[i]); err != nil {
			return 0, nil, pagination.ErrInvalidPageToken
		}
	}
	id, err := uuid.Parse(pos.Keyset[3])
	if err != nil {
		return 0, nil, pagination.ErrInvalidPageToken
	}
	return size, &biz.LogPosition{
		Window: biz.TimeWindow{From: times[0].UTC(), To: times[1].UTC()},
		After:  biz.LogCursor{CreatedAt: times[2].UTC(), ID: id},
	}, nil
}

// nextLogPage 返回下一页令牌（调用方确认还有下一页）：键集为窗口 w 与本页最后一行 last。
func nextLogPage(p *pagination.Pager, w biz.TimeWindow, last biz.LogCursor, hash string) (string, error) {
	return p.Codec().NextKeyset(true, []string{
		logTimeText(w.From), logTimeText(w.To), logTimeText(last.CreatedAt), last.ID.String(),
	}, hash)
}
