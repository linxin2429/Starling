package service

import (
	"time"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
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

// ValidateDLQRecord 按读者写入时的规则校验遥测日志的一条死信。subject 为死信登记的原始地址。
func (c Decoder) ValidateDLQRecord(partition int, r *eventv1.TelemetryRecord, subject string,
	epoch uuid.UUID, from time.Time,
) bool {
	if epoch == uuid.Nil || from.IsZero() || c.Partitions <= 0 || c.Validator == nil {
		return false
	}
	c.SourceEpoch = epoch
	item := frameItem{recordAt: recordAt{partition: partition}}
	c.record(&item, r, WriterTD)
	return item.envelope != nil && item.envelope.Subject == subject && item.message.Invalid == nil &&
		!item.message.Unproven && !item.message.Received.Before(from)
}
