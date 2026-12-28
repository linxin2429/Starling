package sandbox

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

func testVM(t testing.TB) (*programs, *runtime) {
	t.Helper()
	p, err := newPrograms()
	require.NoError(t, err)
	r, err := p.create(clock.Real())
	require.NoError(t, err)
	return p, r
}

func runScript(t testing.TB, code string, fn biz.Function, in biz.Input) biz.Result {
	t.Helper()
	p, r := testVM(t)
	script, err := compile("tenant.js", code)
	require.NoError(t, err)
	return r.run(p, script, fn, in)
}

func TestAllowList(t *testing.T) {
	_, r := testVM(t)
	want := strings.Fields("Object Array String Number Boolean Symbol BigInt Math JSON Date RegExp Map Set Error " +
		"AggregateError TypeError ReferenceError SyntaxError RangeError EvalError URIError ArrayBuffer DataView " +
		"Uint8Array Uint8ClampedArray Int8Array Uint16Array Int16Array Uint32Array Int32Array Float16Array Float32Array " +
		"Float64Array BigInt64Array BigUint64Array parseInt parseFloat isNaN isFinite encodeURI encodeURIComponent " +
		"decodeURI decodeURIComponent NaN Infinity undefined console")
	assert.ElementsMatch(t, want, r.vm.GlobalObject().GetOwnPropertyNames())
	for _, expr := range []string{
		"eval", "Function", "Promise", "Proxy", "WeakMap", "WeakSet", "Iterator", "GoError", "Reflect",
		"(function(){}).constructor", "(function*(){}).constructor", "(async function(){}).constructor",
		"Object.constructor", "console.log.constructor", "process", "setTimeout", "fetch", "require", "Deno", "globalThis",
	} {
		t.Run(expr, func(t *testing.T) {
			out := runScript(t, "const rawDataToProtocol = () => [typeof "+expr+"]", biz.Decode, biz.Input{})
			assert.Equal(t, biz.OK, out.Status)
			assert.JSONEq(t, `["undefined"]`, string(out.Data))
		})
	}
}

func TestRuntime(t *testing.T) {
	for _, tc := range []struct {
		name, script string
		fn           biz.Function
		data         []byte
		status       biz.Status
		want         string
	}{
		{"解码", "function rawDataToProtocol(b){console.log('secret');return {first:b[0],type:b instanceof Uint8Array}}", biz.Decode, []byte{42}, biz.OK, `{"first":42,"type":true}`},
		{"采样时间", "function rawDataToProtocol(b){return {ts:Number(new DataView(b.buffer).getBigInt64(1)),value:b[0]}}", biz.Decode, binary.BigEndian.AppendUint64([]byte{37}, 1770000000000), biz.OK, `{"ts":1770000000000,"value":37}`},
		{"转换", "let transformPayload = (topic,b)=>[topic,b.length]", biz.Transform, nil, biz.OK, `["u/x",0]`},
		{"编码", "const protocolToRawData = j => [0,j.n,255]", biz.Encode, []byte(`{"n":42}`), biz.OK, "\x00*\xff"},
		{"数组缓冲", "var protocolToRawData = () => new Uint8Array([1,2]).buffer", biz.Encode, []byte("{}"), biz.OK, "\x01\x02"},
		{"视图", "function protocolToRawData(){return new Uint8Array([4,5,6]).subarray(1)}", biz.Encode, []byte("{}"), biz.OK, "\x05\x06"},
		{"非字节视图", "function protocolToRawData(){return new Uint8ClampedArray([4,5,6])}", biz.Encode, []byte("{}"), biz.OutputInvalid, ""},
		{"其他类型", "function protocolToRawData(){return new Int8Array(1)}", biz.Encode, []byte("{}"), biz.OutputInvalid, ""},
		{"篡改方法", "JSON.parse = ()=>({}); Array.isArray=()=>false;const protocolToRawData=j=>[j.n]", biz.Encode, []byte(`{"n":42}`), biz.OK, "*"},
		{"JSON 替换", "JSON.stringify = ()=>42;const rawDataToProtocol=()=>({a:2})", biz.Decode, nil, biz.OK, `{"a":2}`},
		{"无入口", "const a=2", biz.Decode, nil, biz.CompileFailed, ""},
		{"空输入抛错", "const rawDataToProtocol=b=>{if(!b.length)throw Error('secret')}", biz.Decode, nil, biz.Exception, ""},
		{"顶层错误", "throw new TypeError('secret')", biz.Decode, nil, biz.Exception, ""},
		{"自定义错误名", "const err=new Error('secret');err.name='secret';throw err", biz.Decode, nil, biz.Exception, ""},
		{"异常对象", "throw {get name(){throw new Error('secret')},toString(){return 'secret'}}", biz.Decode, nil, biz.Exception, ""},
		{"非 JSON 对象", "const rawDataToProtocol=()=>new Date(0)", biz.Decode, nil, biz.OutputInvalid, ""},
		{"包装值", "const rawDataToProtocol=()=>new Number(2)", biz.Decode, nil, biz.OutputInvalid, ""},
		{"自定义序列化", "const rawDataToProtocol=()=>({toJSON(){return 3}})", biz.Decode, nil, biz.OutputInvalid, ""},
		{"序列化异常", "const rawDataToProtocol=()=>({toJSON(){throw new Error('secret')}})", biz.Decode, nil, biz.Exception, ""},
		{"循环引用", "const rawDataToProtocol=()=>{const a={};a.self=a;return a}", biz.Decode, nil, biz.Exception, ""},
		{"函数", "const rawDataToProtocol=()=>()=>1", biz.Decode, nil, biz.OutputInvalid, ""},
		{"异步", "const rawDataToProtocol=async()=>({})", biz.Decode, nil, biz.OutputInvalid, ""},
		{"超长输出", "const rawDataToProtocol=()=>['x'.repeat(262144)]", biz.Decode, nil, biz.OutputTooLarge, ""},
		{"稀疏数组", "const protocolToRawData=()=>new Array(4294967295)", biz.Encode, []byte("{}"), biz.OutputTooLarge, ""},
		{"单个非法字节", "const protocolToRawData=()=>[0,256]", biz.Encode, []byte("{}"), biz.OutputInvalid, ""},
		{"超长编码", "const protocolToRawData=()=>new Uint8Array(262145)", biz.Encode, []byte("{}"), biz.OutputTooLarge, ""},
		{"递归", "function rawDataToProtocol(){return rawDataToProtocol()}", biz.Decode, nil, biz.Exception, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := runScript(t, tc.script, tc.fn, biz.Input{Topic: "u/x", Data: tc.data})
			assert.Equal(t, tc.status, res.Status, res.Message)
			assert.Equal(t, tc.want, string(res.Data))
			assert.NotContains(t, res.Message, "secret")
			if tc.status != biz.OK {
				assert.NotEmpty(t, res.Message)
			}
		})
	}
}

func TestImplementedAndIsolation(t *testing.T) {
	const both = `const protocolToRawData = () => []; function transformPayload(t,b){return [t,b]}`
	for _, tc := range []struct {
		script string
		want   []biz.Function
	}{
		{both, []biz.Function{biz.Encode, biz.Transform}},
		{both + ";function rawDataToProtocol(){throw 'secret'}", []biz.Function{biz.Decode, biz.Encode, biz.Transform}},
		{both + "; throw 'secret'", nil},
	} {
		res := runScript(t, tc.script, biz.Decode, biz.Input{})
		assert.Equal(t, tc.want, res.Implemented)
	}
	const count = "let n=0; const rawDataToProtocol=()=>[n++,typeof Object.a, Object.a=1]"
	for range 2 {
		res := runScript(t, count, biz.Decode, biz.Input{})
		assert.JSONEq(t, `[0,"undefined",1]`, string(res.Data))
	}
}

func TestDisabledSourceMaps(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	require.NoError(t, unix.Mkfifo(fifo, 0o600))
	file := filepath.Join(dir, "test.map")
	require.NoError(t, os.WriteFile(file, []byte("invalid"), 0o600))
	// 让相对路径也指向真实文件。即使解析器打开后忽略了非法内容，也能由内核事件发现。
	t.Chdir(dir)
	monitor, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unix.Close(monitor)) })
	_, err = unix.InotifyAddWatch(monitor, file, unix.IN_OPEN)
	require.NoError(t, err)
	for _, path := range []string{fifo, file, filepath.Base(file), "data:application/json;base64,e30="} {
		res := runScript(t, "function rawDataToProtocol(){\nthrow new TypeError('secret')\n}\n//# sourceMappingURL="+path, biz.Decode, biz.Input{})
		assert.Equal(t, "脚本异常 TypeError（2:7）", res.Message)
		_, err := unix.Read(monitor, make([]byte, 4096))
		require.ErrorIs(t, err, unix.EAGAIN, "编译或执行时打开了源码映射文件 %s", path)
	}
}

func FuzzEncodeBytes(f *testing.F) {
	f.Add([]byte{0, 1, 255}, false)
	f.Add([]byte{10, 32, 55}, true)
	f.Fuzz(func(t *testing.T, b []byte, invalid bool) {
		if len(b) > 1<<12 {
			t.Skip()
		}
		_, r := testVM(t)
		values := make([]any, 0, len(b)+1)
		for _, n := range b {
			values = append(values, int(n))
		}
		if invalid {
			values = append(values, 1.1)
		}
		out := r.encodeBytes(r.vm.NewArray(values...))
		if invalid {
			require.Equal(t, biz.OutputInvalid, out.Status)
			return
		}
		require.Equal(t, biz.OK, out.Status)
		require.True(t, slices.Equal(b, out.Data))
	})
}

func FuzzErrorMessage(f *testing.F) {
	f.Add("秘密")
	f.Add("\x00")
	f.Fuzz(func(t *testing.T, message string) {
		if len(message) > 1<<13 {
			t.Skip()
		}
		_, r := testVM(t)
		err := r.vm.Try(func() { panic(r.vm.NewTypeError("user-marker" + message)) })
		require.NotNil(t, err)
		_, syntax := compile("tenant.js", "const a = ;\n"+strconv.QuoteToASCII("user-marker"+message))
		require.Error(t, syntax)
		for _, out := range []string{r.exception(err).Message, compileMessage(syntax), compileMessage(errors.New("user-marker" + message))} {
			require.LessOrEqual(t, len(out), biz.MaxMessage)
			require.True(t, utf8.ValidString(out))
			require.NotContains(t, out, "user-marker")
		}
	})
}

func BenchmarkDecode(b *testing.B) {
	p, err := newPrograms()
	require.NoError(b, err)
	script, err := compile("tenant.js", "function rawDataToProtocol(b){return {id:b[0],n:b[1]}}")
	require.NoError(b, err)
	for b.Loop() {
		r, err := p.create(clock.Real())
		if err != nil {
			b.Fatal(err)
		}
		if res := r.run(p, script, biz.Decode, biz.Input{Data: make([]byte, 54)}); res.Status != biz.OK {
			b.Fatal(res.Message)
		}
	}
}

func TestRuleTransform(t *testing.T) {
	for _, tc := range []struct {
		code, want string
		status     biz.Status
	}{
		{
			`const nowType = typeof Date, randomType = typeof Math.random;
		let n = 0; function transform(input) { return {n:n++,t:input.t,clock:nowType,random:randomType,host:typeof process}; }`,
			`{"n":0,"t":9,"clock":"undefined","random":"undefined","host":"undefined"}`, biz.OK,
		},
		{`const transform = x => [{temperature:x.t}]`, `[{"temperature":9}]`, biz.OK},
		{`function transformPayload() { return {} }`, "", biz.CompileFailed},
		{`function transform() { throw Error("do_not_print") }`, "", biz.Exception},
		{`const transform = () => 123`, "", biz.OutputInvalid},
		{`const transform = async x => x`, "", biz.OutputInvalid},
		{`const transform = x => ["x".repeat(262144)]`, "", biz.OutputTooLarge},
		{`throw Error("do_not_print");`, "", biz.Exception},
	} {
		for range 2 {
			res := runScript(t, tc.code, biz.RuleTransform, biz.Input{Data: []byte(`{"t":9}`)})
			require.Equal(t, tc.status, res.Status, tc.code)
			require.NotContains(t, res.Message, "do_not_print")
			if res.Status == biz.OK {
				require.JSONEq(t, tc.want, string(res.Data))
			}
		}
	}
	// 规则专池的限制不改变产品脚本约定的 Date 与 Math。
	res := runScript(t, `const rawDataToProtocol = () => [typeof Date, typeof Math.random]`, biz.Decode, biz.Input{})
	require.JSONEq(t, `["function","function"]`, string(res.Data))
}
