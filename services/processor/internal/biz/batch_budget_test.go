package biz

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
)

func budgetProduct(t testing.TB) Product {
	t.Helper()
	integer := tsl.DataType{Type: tsl.TypeInt}
	meter := tsl.DataType{Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: []tsl.Field{
		{Identifier: "x", Name: "读数", DataType: integer},
		{Identifier: "note", Name: "备注", DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 64}}},
	}}}
	array := func(item tsl.DataType, size int) tsl.DataType {
		return tsl.DataType{Type: tsl.TypeArray, Array: &tsl.ArraySpecs{Item: item, MaxSize: size}}
	}
	m := &tsl.Model{Events: []tsl.Event{{Identifier: "warn", Name: "告警", Level: tsl.LevelAlert}}}
	add := func(id string, typ tsl.DataType) {
		m.Properties = append(m.Properties, tsl.Property{Identifier: id, Name: id, DataType: typ, AccessMode: tsl.ReadOnly})
	}
	for i := range 16 {
		add("a"+strconv.Itoa(i), array(integer, 512))
	}
	add("active", tsl.DataType{Type: tsl.TypeBool})
	add("count", integer)
	add("meter", meter)
	add("meters", array(meter, 2))
	p := sampleProduct(t)
	v, err := tsl.Compile(m)
	require.NoError(t, err)
	p.Model.Validator = v
	return p
}

func arraySample(n int, ms int64) string {
	return fmt.Sprintf(`{"value":[%s0],"time":%d}`, strings.Repeat("0,", n-1), ms)
}

// 前 15 个数组占 15 × (1 + 512) 个字段。末数组长 496 时正好 8192。
// 另一个采样组和设备事件用于核对超限时没有部分发布。
func budgetBatch(last, extra string) string {
	var body strings.Builder
	body.WriteString(`{"id":"1","method":"thing.batch.post","params":{"properties":{`)
	body.WriteString(`"active":[{"value":true,"time":1699999999999}],`)
	full := arraySample(512, 1700000000000)
	for i := range 15 {
		fmt.Fprintf(&body, `"a%d":[%s],`, i, full)
	}
	fmt.Fprintf(&body, `"a15":[%s]%s},"events":{"warn":[{"value":{},"time":1700000000000}]}}}`, last, extra)
	return body.String()
}

func TestBatchFieldBudget(t *testing.T) {
	t.Parallel()
	const (
		at      = 1700000000000
		meters  = `,"meters":[{"value":[{},{"x":1,"note":"逗号,与转义\""}],"time":1700000000000}]`
		meter   = `,"meter":[{"value":{"x":1},"time":1700000000000},{"value":{"note":"a"},"time":1700000000000}]`
		unknown = `,"missing":[{"value":[1],"time":1700000000000}]`
	)
	product := budgetProduct(t)
	exact := arraySample(496, at)
	over := arraySample(497, at)
	for _, tc := range []struct {
		name, last, extra string
		lenient           bool
		code              alink.Code
		events            int
	}{
		{"恰好8192", exact, "", false, 200, 3},
		{"多一个字段", over, "", false, 413, 0},
		{"按校正后的毫秒合组", arraySample(497, at+300001), "", false, 413, 0},
		{"相邻毫秒分别计数", arraySample(512, at+1), "", false, 200, 4},
		{"长数组被覆盖", over + "," + exact, "", false, 200, 3},
		{"后值更长", exact + "," + over, "", false, 413, 0},
		{"标量也占一个根", exact, `,"count":[{"value":0,"time":1700000000000}]`, false, 413, 0},
		{"空对象只计根", arraySample(495, at), `,"meter":[{"value":{},"time":1700000000000}]`, false, 200, 3},
		{"结构体数组只计根与叶子", arraySample(493, at), meters, false, 200, 3},
		{"结构体数组超限", arraySample(494, at), meters, false, 413, 0},
		{"结构体合并后超限", arraySample(494, at), meter, false, 413, 0},
		{"严格校验优先", over, unknown, false, 6101, 0},
		{"宽松丢弃后计数", exact, unknown, true, 200, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := product
			p.Config.Lenient = tc.lenient
			e := sampleEnv(p, "thing/batch/post", budgetBatch(tc.last, tc.extra))
			e.ReceiveTime = e.ReceiveTime.Add(500 * time.Microsecond)
			got := evaluate(e, p)
			require.NoError(t, got.err)
			require.Equal(t, tc.code, got.code)
			require.Equal(t, tc.events, len(got.events))
		})
	}
}

func TestBatchFieldBudgetRejectsWholeRequest(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	h.p = budgetProduct(t)
	h.p.Config.Lenient = true
	body := budgetBatch(arraySample(512, 1700000000000), `,"missing":[{"value":1,"time":1700000000000}]`)
	e := h.at(sampleEnv(h.p, "thing/batch/post", body), 1)
	require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e))
	require.Equal(t, []string{"Product1"}, h.checked)
	require.Len(t, h.selections[1], 1)
	d := h.selections[1][0]
	require.Equal(t, alink.CodeTooLarge, d.Code)
	require.Empty(t, d.Events)
	require.Empty(t, d.Dropped)
	require.Empty(t, h.events)
	require.Empty(t, h.live)
	require.Len(t, h.proofs, 1)
	require.Empty(t, h.proofs[0].MaxEventSeq)
	require.Len(t, h.replies, 1)
	reply := decodeReply(h.replies[0])
	require.Equal(t, "1", reply.ID)
	require.Equal(t, alink.CodeTooLarge, reply.Code)
	require.JSONEq(t, "{}", string(reply.Data))
	require.Len(t, h.traces, 1)
	require.Equal(t, "too_large", h.traces[0].Reason)
	require.Equal(t, alink.CodeTooLarge, h.traces[0].Code)
	require.Zero(t, h.traces[0].EventCount)
	require.Empty(t, h.traces[0].Dropped)
}

func TestDecodedBatchFieldBudgetIsPerElement(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	h.p = budgetProduct(t)
	body := budgetBatch(arraySample(497, 1700000000000), "")
	h.decoded.Data = []byte("[" + body + `,{"id":"2","method":"thing.property.post","params":{"active":false}}]`)
	e := h.at(rawEnvelope(h.p), 1)
	require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e))
	require.Len(t, h.events, 1)
	require.Equal(t, e.MID, h.events[0].MID)
	require.Len(t, h.events[0].Points, 1)
	require.Equal(t, "active", h.events[0].Points[0].Identifier)
	require.False(t, h.events[0].Points[0].Value.Bool)
	require.Len(t, h.encodeInput, 1)
	reply := decodeReply(Reply{Payload: h.encodeInput[0].Data})
	require.Equal(t, "1", reply.ID)
	require.Equal(t, alink.CodeTooLarge, reply.Code)
}

func TestBatchFieldBudgetNoReply(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	h.p = budgetProduct(t)
	body := budgetBatch(arraySample(512, 1700000000000), "")
	body = strings.Replace(body, `"id":"1"`, `"id":"1","sys":{"ack":0}`, 1)
	e := h.at(sampleEnv(h.p, "thing/batch/post", body), 1)
	require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e))
	require.Empty(t, h.replies)
	require.Empty(t, h.events)
	require.Len(t, h.selections[1], 1)
	require.Equal(t, alink.CodeTooLarge, h.selections[1][0].Code)
}

func FuzzBatchScalarPaths(f *testing.F) {
	f.Add([]byte{}, "")
	f.Add([]byte{0, 1, 2, 3}, `引号"、逗号,、括号[]{}、反斜线\`)
	f.Fuzz(func(t *testing.T, fields []byte, note string) {
		if len(fields) > 32 || len(note) > 64 {
			return
		}
		items := make([]map[string]any, len(fields))
		note = strings.ToValidUTF8(note, "?")
		want := 0
		for i, mask := range fields {
			item := make(map[string]any)
			if mask&1 != 0 {
				item["x"] = i
			}
			if mask&2 != 0 {
				item["note"] = note
			}
			items[i] = item
			want += len(item)
		}
		raw, err := json.Marshal(items)
		require.NoError(t, err)
		d := jsontext.NewDecoder(bytes.NewBuffer(raw))
		got, err := scalarPaths(d)
		require.NoError(t, err)
		require.Equal(t, want, got)
		d.Reset(bytes.NewBuffer(raw[:len(raw)-1]))
		_, err = scalarPaths(d)
		require.ErrorIs(t, err, ErrEventInvalid)
	})
}
