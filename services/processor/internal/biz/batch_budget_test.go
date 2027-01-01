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

	"github.com/linxin2429/Starling/pkg/idgen"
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

func intArray(n int) string {
	return "[" + strings.Repeat("0,", n-1) + "0]"
}

func budgetPropertyFields(last, extra string) string {
	var body strings.Builder
	full := intArray(512)
	body.WriteByte('{')
	for i := range 15 {
		fmt.Fprintf(&body, `"a%d":%s,`, i, full)
	}
	fmt.Fprintf(&body, `"a15":%s%s}`, last, extra)
	return body.String()
}

func budgetPropertyPost(last, extra string) string {
	return `{"id":"1","method":"thing.property.post","params":` + budgetPropertyFields(last, extra) + `}`
}

func budgetPropertyGetReply(last, extra string) string {
	return `{"id":"cmd-1","method":"thing.property.get","code":200,"msg":"ok","data":` +
		budgetPropertyFields(last, extra) + `}`
}

func TestPropertyPostFieldBudget(t *testing.T) {
	t.Parallel()
	const (
		meters  = `,"meters":[{},{"x":1,"note":"逗号,与转义\""}]`
		unknown = `,"missing":[1]`
	)
	product := budgetProduct(t)
	exact := intArray(496)
	over := intArray(497)
	wrappedExact := `{"value":` + exact + `,"time":1700000000000}`
	wrappedOver := `{"value":` + over + `,"time":1700000000000}`
	for _, tc := range []struct {
		name, last, extra string
		lenient           bool
		code              alink.Code
		events            int
		dropped           []string
		recheck           bool
	}{
		{"恰好8192", exact, "", false, 200, 1, nil, false},
		{"多一个字段", over, "", false, 413, 0, nil, false},
		{"包装形式恰好8192", wrappedExact, "", false, 200, 1, nil, false},
		{"包装形式超限", wrappedOver, "", false, 413, 0, nil, false},
		{"标量也占一个根", exact, `,"count":0`, false, 413, 0, nil, false},
		{"空对象只计根", intArray(495), `,"meter":{}`, false, 200, 1, nil, false},
		{"结构体数组只计根与叶子", intArray(493), meters, false, 200, 1, nil, false},
		{"结构体数组超限", intArray(494), meters, false, 413, 0, nil, false},
		{"严格校验优先", over, unknown, false, 6101, 0, nil, true},
		{"宽松丢弃后恰好达标", exact, unknown, true, 200, 1, []string{"missing"}, true},
		{"宽松丢弃后仍超限", over, unknown, true, 413, 0, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := product
			p.Config.Lenient = tc.lenient
			got := evaluate(sampleEnv(p, "thing/property/post", budgetPropertyPost(tc.last, tc.extra)), p)
			require.NoError(t, got.err)
			require.Equal(t, tc.code, got.code)
			require.Equal(t, tc.events, len(got.events))
			require.Equal(t, tc.dropped, got.dropped)
			require.Equal(t, tc.recheck, got.recheck)
			if tc.code == alink.CodeTooLarge {
				require.Equal(t, "too_large", got.reason)
				require.Zero(t, got.droppedProperties)
			}
		})
	}
}

func TestPropertyPostFieldBudgetRejectsWholeRequest(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	h.p = budgetProduct(t)
	h.p.Config.Lenient = true
	body := budgetPropertyPost(intArray(512), `,"missing":1`)
	e := h.at(sampleEnv(h.p, "thing/property/post", body), 1)
	require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e))
	require.Equal(t, []string{"Product1"}, h.checked)
	require.Len(t, h.selections[1], 1)
	d := h.selections[1][0]
	require.Equal(t, alink.CodeTooLarge, d.Code)
	require.Equal(t, "too_large", d.Reason)
	require.Empty(t, d.Events)
	require.Empty(t, d.Dropped)
	require.Zero(t, d.DroppedProperties)
	require.Empty(t, h.events)
	require.Empty(t, h.live)
	require.Zero(t, h.points["property.dropped"])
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
	require.NotEmpty(t, h.traces[0].Payload)

	noReplyBody := strings.Replace(budgetPropertyPost(intArray(497), ""), `"id":"1"`, `"id":"2","sys":{"ack":0}`, 1)
	e2 := h.at(sampleEnv(h.p, "thing/property/post", noReplyBody), 2)
	require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e2))
	require.Len(t, h.replies, 1, "sys.ack=0 时不应答设备")
	require.Empty(t, h.events)
	require.Len(t, h.selections[2], 1)
	require.Equal(t, alink.CodeTooLarge, h.selections[2][0].Code)
}

func TestPropertyPostFieldBudgetTelemetryLog(t *testing.T) {
	t.Parallel()
	h := telemetryFixture(t, codecDouble{})
	h.p = budgetProduct(t)
	exact := h.telemetry("meter1", budgetPropertyPost(intArray(496), ""))
	over := h.telemetry("meter1", budgetPropertyPost(intArray(497), ""))
	got, err := h.pipe.Assess(t.Context(), []Envelope{exact, over})
	require.NoError(t, err)
	require.Equal(t, []Conclusion{Accepted, Rejected}, conclusions(got))
	require.Len(t, got[0].Records, 1)
	require.Empty(t, got[1].Records)
	require.Equal(t, alink.CodeTooLarge, got[1].Code)
	require.Equal(t, "too_large", got[1].Reason)
	require.Empty(t, got[1].Dropped)

	res := h.pipe.Settle(t.Context(), []Settlement{{Envelope: over, Assessment: got[1]}})
	require.Equal(t, []Result{{Label: "device_error"}}, res)
	require.Len(t, h.replies, 1)
	require.Equal(t, alink.CodeTooLarge, decodeReply(h.replies[0]).Code)
	require.Len(t, h.traces, 1)
	require.Equal(t, alink.CodeTooLarge, h.traces[0].Code)
	require.Equal(t, "too_large", h.traces[0].Reason)
	require.Zero(t, h.traces[0].EventCount)
}

func TestPropertyGetReplyFieldBudget(t *testing.T) {
	t.Parallel()
	const (
		meters  = `,"meters":[{},{"x":1,"note":"逗号,与转义\""}]`
		unknown = `,"missing":[1]`
	)
	product := budgetProduct(t)
	exact := intArray(496)
	over := intArray(497)
	for _, tc := range []struct {
		name, last, extra string
		code              alink.Code
		events            int
		dropped           []string
		droppedProps      int
		recheck           bool
	}{
		{"恰好8192", exact, "", 200, 2, nil, 0, false},
		{"多一个字段丢弃属性保留应答", over, "", 413, 1, nil, 16, false},
		{"空对象只计根", intArray(495), `,"meter":{}`, 200, 2, nil, 0, false},
		{"结构体数组恰好8192", intArray(493), meters, 200, 2, nil, 0, false},
		{"结构体数组超限", intArray(494), meters, 413, 1, nil, 17, false},
		{"未知属性丢弃后恰好达标", exact, unknown, 200, 2, []string{"missing"}, 1, true},
		{"未知属性丢弃后仍超限保留复核与丢弃计数", over, unknown, 413, 1, nil, 17, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := evaluate(sampleEnv(product, "thing/property/get_reply",
				budgetPropertyGetReply(tc.last, tc.extra)), product)
			require.NoError(t, got.err)
			require.Equal(t, tc.code, got.code)
			require.Len(t, got.events, tc.events)
			require.NotNil(t, got.events[0].Command, "必须始终保留 REPLY 事件")
			if tc.events == 1 {
				require.Empty(t, got.events[0].Points)
				require.Equal(t, "too_large", got.reason)
			} else {
				require.NotEmpty(t, got.events[1].Points)
			}
			require.Equal(t, tc.dropped, got.dropped)
			require.Equal(t, tc.droppedProps, got.droppedProperties)
			require.Equal(t, tc.recheck, got.recheck)
		})
	}
}

func TestPropertyGetReplyFieldBudgetDropsPropertyKeepsReply(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	h.p = budgetProduct(t)
	body := budgetPropertyGetReply(intArray(512), `,"missing":1`)
	e := h.at(sampleEnv(h.p, "thing/property/get_reply", body), 1)
	require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e))
	require.Equal(t, []string{"Product1"}, h.checked)
	require.Len(t, h.selections[1], 1)
	d := h.selections[1][0]
	require.Equal(t, alink.CodeTooLarge, d.Code)
	require.Equal(t, alink.CodeTooLarge, d.ReplyCode)
	require.Equal(t, "too_large", d.Reason)
	require.Empty(t, d.Dropped)
	require.Equal(t, 17, d.DroppedProperties)
	require.True(t, d.RecordDedup)
	require.Len(t, h.events, 1)
	require.Equal(t, e.MID, h.events[0].MID)
	require.NotNil(t, h.events[0].Command)
	require.Equal(t, "cmd-1", h.events[0].Command.CommandMID)
	require.Empty(t, h.events[0].Points)
	require.Empty(t, h.live)
	require.Empty(t, h.replies, "property/get_reply 不应答设备")
	require.Zero(t, h.points["property.accepted"])
	require.Equal(t, 17, h.points["property.dropped"])
	require.Len(t, h.proofs, 1)
	require.Equal(t, []int64{101}, h.proofs[0].MaxEventSeq)
	require.Len(t, h.traces, 1)
	require.Equal(t, alink.CodeTooLarge, h.traces[0].Code)
	require.Equal(t, "too_large", h.traces[0].Reason)
	require.Equal(t, 1, h.traces[0].EventCount)
	require.Empty(t, h.traces[0].Dropped)
	require.Len(t, h.traces[0].Payload, 16<<10)

	// 同一设备重发命中去重窗口，不重复发布 REPLY，并保留 413 异常追踪。
	resent := e
	resent.MID = idgen.New()
	resent = h.at(resent, 2)
	require.Equal(t, []Result{{Label: "duplicate"}}, h.run(t, resent))
	require.Len(t, h.events, 1)
	require.Len(t, h.traces, 2)
	require.True(t, h.traces[1].Duplicate)
	require.Equal(t, alink.CodeTooLarge, h.traces[1].Code)
	require.Equal(t, "too_large", h.traces[1].Reason)
}

func TestDecodedPropertyFieldBudgetIsPerElement(t *testing.T) {
	t.Parallel()
	t.Run("up_raw_property_post超限只拒该元素", func(t *testing.T) {
		h := newIngestDouble(t)
		h.p = budgetProduct(t)
		over := budgetPropertyPost(intArray(497), "")
		h.decoded.Data = []byte("[" + over + `,{"id":"2","method":"thing.property.post","params":{"active":true}}]`)
		e := h.at(rawEnvelope(h.p), 1)
		require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e))
		require.Len(t, h.events, 1)
		require.Equal(t, e.MID, h.events[0].MID)
		require.Equal(t, "active", h.events[0].Points[0].Identifier)
		require.Len(t, h.encodeInput, 1)
		reply := decodeReply(Reply{Payload: h.encodeInput[0].Data})
		require.Equal(t, "1", reply.ID)
		require.Equal(t, alink.CodeTooLarge, reply.Code)
	})

	t.Run("up_raw_get_reply超限保留REPLY且不污染请求应答", func(t *testing.T) {
		h := newIngestDouble(t)
		h.p = budgetProduct(t)
		overGet := budgetPropertyGetReply(intArray(497), "")
		h.decoded.Data = []byte("[" + overGet + `,{"id":"2","method":"thing.property.post","params":{"active":true}}]`)
		e := h.at(rawEnvelope(h.p), 1)
		require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e))
		require.Len(t, h.events, 2)
		require.NotNil(t, h.events[0].Command)
		require.Equal(t, "cmd-1", h.events[0].Command.CommandMID)
		require.Equal(t, "active", h.events[1].Points[0].Identifier)
		require.Len(t, h.encodeInput, 1)
		reply := decodeReply(Reply{Payload: h.encodeInput[0].Data})
		require.Equal(t, "2", reply.ID)
		require.Equal(t, alink.CodeOK, reply.Code)
		require.Equal(t, 16, h.points["property.dropped"])
		require.Equal(t, 1, h.points["property.accepted"])
		require.Len(t, h.traces, 1)
		require.Equal(t, alink.CodeTooLarge, h.traces[0].Code)
		require.Equal(t, "too_large", h.traces[0].Reason)
		require.Equal(t, 2, h.traces[0].EventCount)
	})

	t.Run("down_raw_reply_get_reply超限只产出REPLY并留追踪", func(t *testing.T) {
		h := newIngestDouble(t)
		h.p = budgetProduct(t)
		h.decoded.Data = []byte(budgetPropertyGetReply(intArray(497), ""))
		e := sampleEnv(h.p, "thing/model/down_raw_reply", "bin")
		e = h.at(e, 1)
		require.Equal(t, []Result{{Label: "device_error"}}, h.run(t, e))
		require.Len(t, h.events, 1)
		require.NotNil(t, h.events[0].Command)
		require.Empty(t, h.replies)
		require.Empty(t, h.encodeInput)
		require.Equal(t, 16, h.points["property.dropped"])
		require.Len(t, h.traces, 1)
		require.Equal(t, alink.CodeTooLarge, h.traces[0].Code)
		require.Equal(t, "too_large", h.traces[0].Reason)
		require.Equal(t, 1, h.traces[0].EventCount)
	})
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
