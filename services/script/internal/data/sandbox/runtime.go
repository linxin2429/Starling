// Package sandbox 在受限子进程内编译和执行脚本。不向脚本暴露宿主对象或服务端回调。
package sandbox

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/dop251/goja"
	"github.com/dop251/goja/file"
	"github.com/dop251/goja/parser"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

const (
	errorsList = "Error AggregateError TypeError ReferenceError SyntaxError RangeError EvalError URIError"
	allowList  = errorsList + " Object Array String Number Boolean Symbol BigInt Math JSON Date RegExp Map Set" +
		" ArrayBuffer DataView Uint8Array Uint8ClampedArray Int8Array Uint16Array Int16Array Uint32Array Int32Array" +
		" Float16Array Float32Array Float64Array BigInt64Array BigUint64Array parseInt parseFloat isNaN isFinite" +
		" encodeURI encodeURIComponent decodeURI decodeURIComponent NaN Infinity undefined"
)

// 在租户代码之前保存固有方法的引用。类型化数组须使用内置的类型标记，不能信任可覆盖的 constructor。
const initSource = `
(() => {
    "use strict";
    const proto = Object.getPrototypeOf;
    for (const f of [function(){}, function*(){}, async function(){}]) {
        delete proto(f).constructor;
    }
    // 删除构造器后屏蔽从 Object.prototype 继承的同名属性。
    Object.defineProperty(proto(function(){}), "constructor", {value: undefined});
    const isArray = Array.isArray, integer = Number.isInteger, U8 = Uint8Array;
    const tag = Object.getOwnPropertyDescriptor(proto(U8.prototype), Symbol.toStringTag).get;
    const apply = Reflect.apply;
    return {
        console: {log(){}, info(){}, warn(){}, error(){}, debug(){}},
        encode(v, max) {
            if (apply(tag, v, []) === "Uint8Array") return v;
            if (!isArray(v)) return undefined;
            const n = v.length;
            if (n > max) return false;
            const b = new U8(n);
            for (let i = 0; i < n; ++i) {
                const x = v[i];
                if (!integer(x) || x < 0 || x > 255) return undefined;
                b[i] = x;
            }
            return b;
        }
    };
})()`

// 同一运行时内的固定查询也能查到 let 和 const 声明的入口。
const entriesSource = `[
    typeof rawDataToProtocol === "function" ? rawDataToProtocol : undefined,
    typeof protocolToRawData === "function" ? protocolToRawData : undefined,
    typeof transformPayload === "function" ? transformPayload : undefined
]`

// programs 是各运行时共用的固定内容。removed 是白名单之外的全局名称，只由 goja 的版本决定。
type programs struct {
	init, entries, ruleEntry *goja.Program
	removed                  []string
}

func newPrograms() (*programs, error) {
	p := new(programs)
	allowed := strings.Fields(allowList)
	// 枚举会使 goja 创建全部内建对象，因此只在启动时做一次。
	for _, name := range goja.New().GlobalObject().GetOwnPropertyNames() {
		if !slices.Contains(allowed, name) {
			p.removed = append(p.removed, name)
		}
	}
	var err error
	if p.init, err = compile("bootstrap.js", initSource); err != nil {
		return nil, err
	}
	if p.entries, err = compile("entries.js", entriesSource); err != nil {
		return nil, err
	}
	const entry = `typeof transform === "function" ? transform : undefined`
	if p.ruleEntry, err = compile("transform.js", entry); err != nil {
		return nil, err
	}
	return p, nil
}

func compile(name, code string) (*goja.Program, error) {
	ast, err := goja.Parse(name, code, parser.WithDisableSourceMaps)
	if err != nil {
		return nil, err
	}
	return goja.CompileAST(ast, false)
}

type runtime struct {
	vm                       *goja.Runtime
	parse, stringify, encode goja.Callable
	uint8Array               goja.Value
	errors                   map[*goja.Object]string
}

func (p *programs) create(clk clock.Clock) (*runtime, error) {
	vm := goja.New()
	vm.SetMaxCallStackSize(1000)
	vm.SetTimeSource(clk.Now)
	vm.SetParserOptions(parser.WithDisableSourceMaps)
	init, err := vm.RunProgram(p.init)
	if err != nil {
		return nil, err
	}
	helpers := init.ToObject(vm)
	for _, name := range p.removed {
		if err := vm.GlobalObject().Delete(name); err != nil {
			return nil, err
		}
	}
	if err := vm.Set("console", helpers.Get("console")); err != nil {
		return nil, err
	}
	r := &runtime{vm: vm, uint8Array: vm.Get("Uint8Array"), errors: make(map[*goja.Object]string)}
	json := vm.Get("JSON").ToObject(vm)
	r.parse, _ = goja.AssertFunction(json.Get("parse"))
	r.stringify, _ = goja.AssertFunction(json.Get("stringify"))
	r.encode, _ = goja.AssertFunction(helpers.Get("encode"))
	for name := range strings.FieldsSeq(errorsList) {
		proto := vm.Get(name).ToObject(vm).Get("prototype").ToObject(vm)
		r.errors[proto] = name
	}
	return r, nil
}

func (r *runtime) run(p *programs, script *goja.Program, fn biz.Function, in biz.Input) biz.Result {
	if fn == biz.RuleTransform {
		return r.runRule(p, script, in)
	}
	if _, err := r.vm.RunProgram(script); err != nil {
		return r.exception(err)
	}
	entries, err := r.vm.RunProgram(p.entries)
	if err != nil {
		return r.exception(err)
	}
	obj := entries.ToObject(r.vm)
	var entry goja.Callable
	var implemented []biz.Function
	for i, name := range []string{"0", "1", "2"} {
		if f, ok := goja.AssertFunction(obj.Get(name)); ok {
			id := []biz.Function{biz.Decode, biz.Encode, biz.Transform}[i]
			implemented = append(implemented, id)
			if id == fn {
				entry = f
			}
		}
	}
	if entry == nil {
		return biz.Result{Status: biz.CompileFailed, Message: "未定义所需的入口函数", Implemented: implemented}
	}
	res := r.call(entry, fn, in)
	res.Implemented = implemented
	return res
}

// 规则转换可在首次结果提交前重算。必须在租户顶层代码执行前移除时钟和随机入口。
func (r *runtime) runRule(p *programs, script *goja.Program, in biz.Input) biz.Result {
	if err := r.vm.GlobalObject().Delete("Date"); err != nil {
		return invalid()
	}
	if err := r.vm.Get("Math").ToObject(r.vm).Delete("random"); err != nil {
		return invalid()
	}
	if _, err := r.vm.RunProgram(script); err != nil {
		return r.exception(err)
	}
	value, err := r.vm.RunProgram(p.ruleEntry)
	if err != nil {
		return r.exception(err)
	}
	entry, ok := goja.AssertFunction(value)
	if !ok {
		return biz.Result{Status: biz.CompileFailed, Message: "未定义所需的入口函数"}
	}
	return r.call(entry, biz.RuleTransform, in)
}

func (r *runtime) call(entry goja.Callable, fn biz.Function, in biz.Input) biz.Result {
	var value goja.Value
	var err error
	if fn == biz.Encode || fn == biz.RuleTransform {
		value, err = r.parse(goja.Undefined(), r.vm.ToValue(string(in.Data)))
		if err != nil {
			return r.exception(err)
		}
		value, err = entry(goja.Undefined(), value)
	} else {
		buf := r.vm.NewArrayBuffer(in.Data)
		var data *goja.Object
		data, err = r.vm.New(r.uint8Array, r.vm.ToValue(buf))
		if err != nil {
			return r.exception(err)
		}
		if fn == biz.Transform {
			value, err = entry(goja.Undefined(), r.vm.ToValue(in.Topic), data)
		} else {
			value, err = entry(goja.Undefined(), data)
		}
	}
	if err != nil {
		return r.exception(err)
	}
	if value.ExportType() == reflect.TypeFor[*goja.Promise]() {
		return invalid()
	}
	if fn == biz.Encode {
		return r.encodeBytes(value)
	}
	return r.encodeJSON(value)
}

func (r *runtime) encodeJSON(value goja.Value) biz.Result {
	s, err := r.stringify(goja.Undefined(), value)
	if err != nil {
		return r.exception(err)
	}
	if goja.IsUndefined(s) {
		return invalid()
	}
	text := s.String()
	if text == "" || text[0] != '{' && text[0] != '[' {
		return invalid()
	}
	if len(text) > biz.MaxPayload {
		return tooLarge()
	}
	return biz.Result{Status: biz.OK, Data: []byte(text)}
}

func (r *runtime) encodeBytes(value goja.Value) biz.Result {
	var data []byte
	if value.ExportType() == reflect.TypeFor[goja.ArrayBuffer]() {
		buf, ok := value.Export().(goja.ArrayBuffer)
		if !ok {
			return invalid()
		}
		data = buf.Bytes()
	} else {
		result, err := r.encode(goja.Undefined(), value, r.vm.ToValue(biz.MaxPayload))
		if err != nil {
			return r.exception(err)
		}
		if goja.IsUndefined(result) {
			return invalid()
		}
		var ok bool
		if data, ok = result.Export().([]byte); !ok {
			return tooLarge()
		}
	}
	if len(data) > biz.MaxPayload {
		return tooLarge()
	}
	return biz.Result{Status: biz.OK, Data: slices.Clone(data)}
}

func invalid() biz.Result {
	return biz.Result{Status: biz.OutputInvalid, Message: "输出格式无效"}
}

func tooLarge() biz.Result {
	return biz.Result{Status: biz.OutputTooLarge, Message: "输出超过单条大小上限"}
}

// 不调用异常对象的 Error、String 或 name，防止再次执行租户代码和泄露报文。
func (r *runtime) exception(err error) biz.Result {
	kind := "Error"
	var pos file.Position
	if e, ok := errors.AsType[*goja.Exception](err); ok {
		if obj, ok := e.Value().(*goja.Object); ok {
			if standard := r.errors[obj.Prototype()]; standard != "" {
				kind = standard
			}
		}
		for _, f := range e.Stack() {
			if f.SrcName() == "tenant.js" {
				pos = f.Position()
				break
			}
		}
	} else if _, ok := errors.AsType[*goja.InterruptedError](err); ok {
		return biz.Result{Status: biz.Timeout, Message: "脚本执行超时"}
	}
	return biz.Result{Status: biz.Exception, Message: location("脚本异常 "+kind, pos)}
}

func compileMessage(err error) string {
	var pos file.Position
	if list, ok := errors.AsType[parser.ErrorList](err); ok && len(list) != 0 {
		pos = list[0].File.Position(list[0].Offset)
	} else if syntax, ok := errors.AsType[*goja.CompilerSyntaxError](err); ok && syntax.File != nil {
		pos = syntax.File.Position(syntax.Offset)
	}
	return location("语法错误", pos)
}

func location(msg string, pos file.Position) string {
	if pos.Line <= 0 {
		return msg
	}
	return fmt.Sprintf("%s（%d:%d）", msg, pos.Line, pos.Column)
}
