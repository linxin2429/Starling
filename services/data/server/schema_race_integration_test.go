//go:build integration

package server

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// badPublish 让 v2 发布事件因结构版本不一致进入死信。在同一张表混入超长字段，
// 依据每一行的回读结果检验坏消息没有妨碍合法写入通过补偿加列和加宽。
func (r *writerRig) badPublish(t *testing.T) {
	t.Helper()
	r.product, r.device = idgen.New(), idgen.New()
	r.products.version.Store(1)
	writer := r.run(t, "reconcile-column", conf.UnitWriter)
	defer writer.stop()
	r.ensureModel(t, 1)
	r.products.version.Store(2)
	bad := r.modelEvent(t, 2, 1)
	r.acked(t, r.send(t, bad), service.DomainTSL)
	r.deadLetter(t, service.DomainTSL, bad)

	at := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Second)
	tooLong := r.property(at.Add(-time.Second), textPoint(strings.Repeat("X", 129)))
	const n = 16
	var last mq.PubAck
	want := make(map[int64]string, n)
	for i := int64(1); i <= n; i++ {
		if i == n/2 {
			r.send(t, tooLong)
		}
		v := rpm(220 + i)
		v.PropertyId = "voltage"
		want[i] = fmt.Sprintf("confirm-new-width-%02d", i)
		last = r.send(t, r.property(at.Add(time.Duration(i)*time.Millisecond), rpm(i), v, textPoint(want[i])))
	}
	r.acked(t, last, service.WriterTD, service.WriterLatest)
	r.deadLetter(t, service.WriterTD, tooLong)
	require.Equal(t, uint64(2), r.deadLetters(t))
	r.latest(t, n, true)
	r.checkWidenedRows(t, want)
}

func (r *writerRig) deadLetter(t *testing.T, consumer string, event mq.Event) {
	t.Helper()
	msg, err := r.conn.DLQNext(t.Context(), 1, mq.DLQSubject("data", consumer))
	require.NoError(t, err)
	assert.Equal(t, event.ID.String(), msg.ID())
	assert.Equal(t, event.Subject, msg.Header.Get(mq.HeaderDLQSubject))
	assert.Equal(t, consumer, msg.Header.Get(mq.HeaderDLQConsumer))
}

func (r *writerRig) checkWidenedRows(t *testing.T, want map[int64]string) {
	t.Helper()
	type sample struct {
		rpm, voltage int64
		text         string
	}
	query := r.query("iot_d90", r.stable(), tdx.Col("c_rpm"), tdx.Col("c_voltage"), tdx.Col("c_text"))
	rows, _, err := tdx.QueryRows(t.Context(), r.admin, query, func(row *sql.Rows) (sample, error) {
		var s sample
		err := row.Scan(&s.rpm, &s.voltage, &s.text)
		return s, err
	})
	require.NoError(t, err)
	require.Len(t, rows, len(want))
	for _, s := range rows {
		assert.Equal(t, s.rpm+220, s.voltage)
		assert.Equal(t, want[s.rpm], s.text)
		delete(want, s.rpm)
	}
	assert.Empty(t, want)
}
