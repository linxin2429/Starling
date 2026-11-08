package gb28181

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/text/encoding/simplifiedchinese"
)

func sampleCatalog() CatalogResponse {
	return CatalogResponse{
		CmdType: CmdCatalog, SN: 7, DeviceID: "34020000001320000001", SumNum: 2,
		DeviceList: CatalogList{Num: 2, Items: []CatalogItem{
			{DeviceID: "34020000001310000001", Name: "东门入口", Manufacturer: "模拟厂商", Status: "ON", Parental: 0},
			{DeviceID: "34020000001310000002", Name: "地下车库B2", Address: "深圳市南山区", Status: "OFF"},
		}},
	}
}

func TestMarshalMANSCDPRoundTrip(t *testing.T) {
	t.Parallel()
	want := sampleCatalog()
	body, err := MarshalMANSCDP(want)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(body, []byte(`<?xml version="1.0" encoding="GB2312"?>`)))
	// 报文体必须是 GB2312/GBK 编码：直接按 UTF-8 解释时中文不应出现。
	assert.NotContains(t, string(body), "东门入口")
	gbk, err := simplifiedchinese.GBK.NewEncoder().String("东门入口")
	require.NoError(t, err)
	assert.Contains(t, string(body), gbk)

	env, err := PeekMANSCDP(body)
	require.NoError(t, err)
	assert.Equal(t, Envelope{Category: CategoryResponse, CmdType: CmdCatalog, SN: 7, DeviceID: want.DeviceID}, env)

	var got CatalogResponse
	require.NoError(t, UnmarshalMANSCDP(body, &got))
	got.XMLName = want.XMLName
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("round trip mismatch (-want +got):\n%s", diff)
	}
}

func TestMarshalMANSCDPUnsupportedRune(t *testing.T) {
	t.Parallel()
	// 表情符号无法用 GBK 表示，必须报错而不是静默替换。
	_, err := MarshalMANSCDP(Keepalive{CmdType: CmdKeepalive, Status: "OK😀"})
	require.Error(t, err)
	_, err = MarshalMANSCDP(make(chan int))
	require.Error(t, err)
}

func TestUnmarshalMANSCDPEncodings(t *testing.T) {
	t.Parallel()
	gbkName, err := simplifiedchinese.GBK.NewEncoder().String("北门")
	require.NoError(t, err)
	item := func(name string) string {
		return "<Response><CmdType>Catalog</CmdType><SN>1</SN><DeviceID>34020000001320000001</DeviceID>" +
			"<SumNum>1</SumNum><DeviceList Num=\"1\"><Item><DeviceID>34020000001310000001</DeviceID>" +
			"<Name>" + name + "</Name></Item></DeviceList></Response>"
	}
	tests := []struct {
		name    string
		body    string
		want    string
		wantErr bool
	}{
		{name: "gb2312 declared", body: `<?xml version="1.0" encoding="GB2312"?>` + item(gbkName), want: "北门"},
		{name: "gbk declared", body: `<?xml version='1.0' encoding='gbk'?>` + item(gbkName), want: "北门"},
		{name: "gb2312 declared but utf8", body: `<?xml version="1.0" encoding="GB2312"?>` + item("北门"), want: "北门"},
		{name: "no declaration gbk", body: item(gbkName), want: "北门"},
		// 「路」「小楼」「目」的 GBK 编码恰好是合法 UTF-8（·、С¥、Ŀ），必须按声明的 GB 系列解码。
		{
			name: "short gbk valid as utf8", want: "路",
			body: `<?xml version="1.0" encoding="GB2312"?>` + item(encodeGBK(t, "路")),
		},
		{name: "gbk valid as utf8 no decl", body: item(encodeGBK(t, "小楼")), want: "小楼"},
		{name: "gbk valid as utf8 mixed", body: item(encodeGBK(t, "A目1")), want: "A目1"},
		{
			name: "gb2312 declared utf8 punct", want: "北门（东）—1号",
			body: `<?xml version="1.0" encoding="GB2312"?>` + item("北门（东）—1号"),
		},
		{name: "utf8 declared", body: `<?xml version="1.0" encoding="UTF-8"?>` + item("北门"), want: "北门"},
		{name: "utf8 declared invalid", body: `<?xml version="1.0" encoding="UTF-8"?>` + item(gbkName), wantErr: true},
		{name: "unsupported charset", body: `<?xml version="1.0" encoding="BIG5"?>` + item("x"), wantErr: true},
		{name: "empty", body: "", wantErr: true},
		{name: "broken xml", body: "<Response><CmdType>", wantErr: true},
		{name: "too large", body: strings.Repeat(" ", MaxMANSCDPSize+1), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var got CatalogResponse
			err := UnmarshalMANSCDP([]byte(tt.body), &got)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrMANSCDP)
				return
			}
			require.NoError(t, err)
			require.Len(t, got.DeviceList.Items, 1)
			assert.Equal(t, tt.want, got.DeviceList.Items[0].Name)
		})
	}
}

func TestPeekMANSCDP(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		body    string
		want    Envelope
		wantErr bool
	}{
		{
			name: "keepalive",
			body: "<Notify><CmdType> Keepalive </CmdType><SN>3</SN><DeviceID>34020000001320000001</DeviceID></Notify>",
			want: Envelope{Category: CategoryNotify, CmdType: CmdKeepalive, SN: 3, DeviceID: "34020000001320000001"},
		},
		{
			name: "query", body: "<Query><CmdType>Catalog</CmdType><SN>1</SN></Query>",
			want: Envelope{Category: CategoryQuery, CmdType: CmdCatalog, SN: 1},
		},
		{
			name: "control", body: "<Control><CmdType>DeviceControl</CmdType></Control>",
			want: Envelope{Category: CategoryControl, CmdType: "DeviceControl"},
		},
		{name: "unknown root", body: "<Foo><CmdType>Catalog</CmdType></Foo>", wantErr: true},
		{name: "missing cmdtype", body: "<Notify><SN>1</SN></Notify>", wantErr: true},
		{name: "bad sn", body: "<Notify><CmdType>Keepalive</CmdType><SN>x</SN></Notify>", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := PeekMANSCDP([]byte(tt.body))
			if tt.wantErr {
				require.ErrorIs(t, err, ErrMANSCDP)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestPaginateCatalog(t *testing.T) {
	t.Parallel()
	items := make([]CatalogItem, 0, 7)
	for i := range 7 {
		items = append(items, CatalogItem{
			DeviceID: "3402000000131000000" + string(rune('1'+i)), Name: "通道" + string(rune('A'+i)),
			Manufacturer: "模拟厂商", Model: "SIM-IPC", Owner: "Owner", CivilCode: "3402000000",
			Address: "测试地址", Status: "ON",
		})
	}
	pages, err := PaginateCatalog("34020000001320000001", 9, items, DefaultCatalogBudget)
	require.NoError(t, err)
	require.Greater(t, len(pages), 1, "目录应被拆分成多条报文")
	got := make([]CatalogItem, 0, len(items))
	for _, body := range pages {
		assert.LessOrEqual(t, len(body), DefaultCatalogBudget)
		var resp CatalogResponse
		require.NoError(t, UnmarshalMANSCDP(body, &resp))
		assert.Equal(t, 7, resp.SumNum)
		assert.Equal(t, 9, resp.SN)
		assert.Equal(t, len(resp.DeviceList.Items), resp.DeviceList.Num)
		got = append(got, resp.DeviceList.Items...)
	}
	assert.Equal(t, items, got)

	single, err := PaginateCatalog("34020000001320000001", 1, items, TCPCatalogBudget)
	require.NoError(t, err)
	assert.Len(t, single, 1)

	empty, err := PaginateCatalog("34020000001320000001", 1, nil, DefaultCatalogBudget)
	require.NoError(t, err)
	require.Len(t, empty, 1)

	_, err = PaginateCatalog("34020000001320000001", 1, items, 100)
	require.ErrorIs(t, err, ErrCatalogItemTooLarge)
}

func FuzzUnmarshalMANSCDP(f *testing.F) {
	seed, err := MarshalMANSCDP(sampleCatalog())
	require.NoError(f, err)
	f.Add(seed)
	f.Add([]byte("<Notify><CmdType>Keepalive</CmdType><SN>1</SN><DeviceID>1</DeviceID><Status>OK</Status></Notify>"))
	f.Add([]byte(`<?xml version="1.0" encoding="GB2312"?><Query><CmdType>Catalog</CmdType></Query>`))
	f.Add([]byte{0xff, 0xfe, 0x00})
	f.Fuzz(func(t *testing.T, data []byte) {
		var resp CatalogResponse
		err := UnmarshalMANSCDP(data, &resp)
		if len(data) > MaxMANSCDPSize {
			require.Error(t, err)
		}
		if err != nil {
			require.ErrorIs(t, err, ErrMANSCDP)
			return
		}
		// 能解码的目录项重新编码后（若字符可用 GBK 表示）必须能再次解码出相同内容。
		resp.XMLName.Local = CategoryResponse
		again, err := MarshalMANSCDP(resp)
		if err != nil {
			return
		}
		var back CatalogResponse
		require.NoError(t, UnmarshalMANSCDP(again, &back))
		require.Len(t, back.DeviceList.Items, len(resp.DeviceList.Items))
	})
}

func encodeGBK(t *testing.T, s string) string {
	t.Helper()
	out, err := simplifiedchinese.GBK.NewEncoder().String(s)
	require.NoError(t, err)
	return out
}

func TestPlausibleChineseUTF8(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in   string
		want bool
	}{
		{in: "ascii only", want: true},
		{in: "北门摄像机", want: true},
		{in: "通道（一）・１号\uFEFF—", want: true},
		{in: "·", want: false},
		{in: "С¥", want: false},
		{in: "温度°", want: false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, plausibleChineseUTF8([]byte(tt.in)), tt.in)
	}
}
