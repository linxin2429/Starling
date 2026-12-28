// Package assets 提供本机压测与端到端测试共用的物模型、解析脚本及透传协议样例。
package assets

import (
	"embed"
	"encoding/binary"
	"encoding/json/v2"
	"fmt"
)

//go:embed json*.json vectors.json raw4.js
var files embed.FS

// Model 返回一份可由物模型导入接口直接接收的 TSL 文档。
func Model(profile string) ([]byte, error) {
	switch profile {
	case "raw4":
		profile = "json4"
	case "json2", "json4", "json8", "json16", "json32":
	default:
		return nil, fmt.Errorf("未知的压测产品类型 %q", profile)
	}
	return files.ReadFile(profile + ".json")
}

// RawScript 返回 raw4 的脚本源码。仅供非生产环境的 script-runner 隔离执行。
func RawScript() string { return string(mustRead("raw4.js")) }

// Vector 是一条脚本输入与期望输出。编码入口的输入和解码入口的输出是 JSON。
type Vector struct {
	Name     string `json:"name"`
	Function string `json:"function"`
	Input    []byte `json:"input"`
	Output   []byte `json:"output"`
	Invalid  bool   `json:"invalid"`
}

// Vectors 每次返回独立的样例，Invalid 为真时脚本应拒绝输入。
func Vectors() []Vector {
	var result []Vector
	if err := json.Unmarshal(mustRead("vectors.json"), &result, json.RejectUnknownMembers(true)); err != nil {
		panic(err)
	}
	return result
}

func mustRead(name string) []byte {
	data, err := files.ReadFile(name)
	if err != nil {
		panic(err)
	}
	return data
}

// BusyFrame 仅更改有界计算样例的循环次数，供对目标池的脚本执行耗时做校准。
func BusyFrame(iterations uint32) []byte {
	for _, v := range Vectors() {
		if v.Name == "busy_padded" {
			binary.BigEndian.PutUint32(v.Input[13+int(v.Input[3]):], iterations)
			return v.Input
		}
	}
	panic("缺少校准帧")
}
