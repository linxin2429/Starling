package mq

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
)

func TestDeliveryPublishedAt(t *testing.T) {
	t.Parallel()
	published := time.Unix(1_790_000_000, 123).UTC()
	observed := published.AddDate(0, -3, 0)
	d := Delivery{Message: Message{Header: nats.Header{HeaderTime: {observed.Format(TimeLayout)}}}}
	assert.True(t, d.PublishedAt().IsZero())
	d.meta = &jetstream.MsgMetadata{Timestamp: published, NumDelivered: 1}
	assert.Equal(t, published, d.PublishedAt())
	d.meta.NumDelivered++
	assert.Equal(t, published, d.PublishedAt())
}
