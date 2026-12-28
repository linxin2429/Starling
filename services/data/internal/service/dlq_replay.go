package service

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/mq"
)

// ValidateDLQEvent 按实际写入时的信封、分区、载荷和来源校验重放。
// 属性必须拥有首次规范化坐标与每个点的资格位，不能借重放补齐或重算。
func (c Decoder) ValidateDLQEvent(m *mq.Message, epoch uuid.UUID, from time.Time) bool {
	if epoch == uuid.Nil || from.IsZero() || c.Partitions <= 0 || c.Validator == nil {
		return false
	}
	c.SourceEpoch = epoch
	record, err := c.Decode(m, WriterTD)
	return err == nil && !record.Unproven && !record.Received.Before(from)
}
