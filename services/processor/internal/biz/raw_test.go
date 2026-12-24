package biz

import (
	"crypto/sha256"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
)

func TestRawElements(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	for _, tc := range []struct {
		name, body string
		down, sim  bool
		code       alink.Code
		events     int
		ack        bool
	}{
		{"错误输出", "not json", false, false, 6801, 0, true},
		{"空数组", "[]", false, false, 200, 0, false},
		{"数组元素非法", "[true]", false, false, 6801, 0, true},
		{"对象无方法", `{"params":{}}`, false, false, 6801, 0, true},
		{"非法请求无需应答", `{"id":2,"method":"thing.property.post","sys":{"ack":0}}`, false, false, 400, 0, false},
		{"未知方法", `{"method":"x","params":{}}`, false, false, 501, 0, true},
		{"暂不支持", `{"method":"thing.pack.post","params":{}}`, false, false, 501, 0, true},
		{"下行请求", `{"method":"thing.property.set","params":{}}`, false, false, 400, 0, true},
		{"非模型", `{"method":"thing.log.post","params":{}}`, false, false, 400, 0, true},
		{"OTA", `{"method":"ota.device.inform","params":{}}`, false, false, 400, 0, true},
		{"无 ID 请求", `{"method":"thing.property.post","params":{"power":2}}`, false, false, 200, 1, true},
		{"无 ID 应答", `{"method":"thing.property.get","code":200}`, false, false, 6801, 0, false},
		{"无 code 应答", `{"method":"thing.property.set","id":123,"params":{}}`, true, false, 6801, 0, false},
		{"应答不合法", `{"method":"thing.property.set","id":123}`, true, false, 6801, 0, false},
		{"下行应答", `{"method":"thing.property.get","code":200,"id":"1","data":{"power":7}}`, true, false, 200, 2, false},
		{"请求填 code", `{"method":"thing.property.post","id":"1","code":200}`, false, false, 400, 0, false},
		{"模拟应答", `[{"method":"thing.property.post","params":{"foo":3}},{"method":"thing.service.open","code":200,"id":"1"},{"method":"thing.property.post","params":{"active":true}}]`, false, true, 403, 1, false},
		{"模拟非法应答", `{"method":"thing.property.get","code":200}`, false, true, 403, 0, false},
		{"模拟下行", `{"method":"thing.property.get","code":200,"id":"1"}`, true, true, 403, 0, false},
		{"点数上限", batchPayload(500), false, false, 200, 500, true},
		{"总数过多", "[" + batchPayload(499) + `,{"method":"thing.property.get","code":200,"id":"1"}]`, false, false, 413, 0, true},
		{"数量攻击", "[" + strings.Repeat(`{"method":"thing.property.post","id":"1","params":{}},`, 3999) + `{}]`, false, false, 413, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "thing/model/up_raw"
			if tc.down {
				path = "thing/model/down_raw_reply"
			}
			e := sampleEnv(p, path, "abc")
			e.Simulated = tc.sim
			r := classify(e)
			ms := prepare(e, r, p, false, ScriptOutput{Code: 200, Data: []byte(tc.body)})
			v := ms.decide(e, p)
			require.Equal(t, tc.code, v.code)
			require.Len(t, v.events, tc.events)
			require.Equal(t, tc.ack, ms.expectsReply(e, r))
			for i := range v.events {
				require.Equal(t, idgen.Derive(e.MID, uint32(i)), v.events[i].MID)
				if tc.sim {
					require.True(t, v.events[i].Simulated)
					require.Nil(t, v.events[i].Command)
				}
			}
		})
	}
}

func TestRawBadRequestReply(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	e := sampleEnv(p, "thing/model/up_raw", "body")
	r := classify(e)
	ms := decodeRaw(e, r, []byte(`{"id":2,"method":"thing.property.post"}`))
	v := ms.decide(e, p)
	reply, err := ms.reply(e, r, v)
	require.NoError(t, err)
	got, err := alink.ParseReply(reply.Payload)
	require.NoError(t, err)
	require.Equal(t, "2", got.ID)
	require.Equal(t, "thing.property.post", got.Method)
	require.Equal(t, alink.CodeBadRequest, got.Code)
}

func TestRawAck(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	e := sampleEnv(p, "thing/model/up_raw", "body")
	r := classify(e)
	out := ScriptOutput{Code: alink.CodeOK, Data: []byte(`[
		{"id":"command","method":"thing.property.set","code":404},
		{"id":"quiet","method":"thing.property.post","sys":{"ack":0},"params":{"nope":1}},
		{"id":"read","method":"thing.property.get","code":200,"data":{"active":true}},
		{"id":"power","method":"thing.property.post","params":{"power":120}},
		{"id":"second","method":"thing.property.post","params":{"power":1}}
	]`)}
	ms := prepare(e, r, p, false, out)
	v := ms.decide(e, p)
	require.Equal(t, alink.CodePropertyNotFound, v.code)
	require.Equal(t, alink.CodePropertyRange, v.savedCode(&ms))
	require.Len(t, v.events, 4)
	for i := range v.events {
		require.Equal(t, idgen.Derive(e.MID, uint32(i)), v.events[i].MID)
	}
	require.Equal(t, "command", ms.id)
	require.Equal(t, "quiet", ms.replyID)
	require.True(t, ms.expectsReply(e, r))
	reply, err := ms.reply(e, r, v)
	require.NoError(t, err)
	require.Equal(t, e.Topic+"_reply", reply.Topic)
	require.Equal(t, e.ConnectionID, reply.ConnectionID)
	require.JSONEq(t, `{"id":"quiet","method":"thing.property.post","code":6103,"msg":"tsl rejected: power","data":{}}`, string(reply.Payload))
	k, ok := ms.dedup(e)
	require.True(t, ok)
	digest := sha256.Sum256([]byte("thing.property.set\x00command\x00body"))
	require.Equal(t, [8]byte(digest[:8]), k.Digest)
	require.Equal(t, e.ReceiveTime.Unix()/300, k.Bucket)
	e.Simulated = true
	_, ok = ms.dedup(e)
	require.False(t, ok)
	p.Model = Model{Err: ErrProductUnavailable}
	v = ms.decide(e, p)
	require.ErrorIs(t, v.err, ErrProductUnavailable)
	require.Len(t, v.events, 1)
}

func TestTruncation(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	p.Config.Lenient = true
	long := strings.Repeat("泵", 33)
	e := sampleEnv(p, "thing/batch/post", `{"id":1,"params":{"properties":{"`+long+`":[{"value":1,"time":"`+long+`"}]}}}`)
	r := classify(e)
	ms := prepare(e, r, p, false, ScriptOutput{})
	v := ms.decide(e, p)
	require.Len(t, v.dropped, 1)
	require.True(t, utf8.ValidString(v.dropped[0]))
	require.Equal(t, strings.Repeat("泵", 21)+`@"`+strings.Repeat("泵", 10), v.dropped[0])
	reply, err := ms.reply(e, r, v)
	require.NoError(t, err)
	got, err := alink.ParseReply(reply.Payload)
	require.NoError(t, err)
	require.Contains(t, string(got.Data), "dropped")
	require.Empty(t, ms.trace(e, p, v).Payload)
	e.Payload = make([]byte, 1<<17)
	p.Config.Debug = true
	require.Len(t, ms.trace(e, p, v).Payload, 16<<10)
	p.Config.Debug = false
	require.Len(t, ms.trace(e, p, duplicate(6109, false)).Payload, 16<<10)
}
