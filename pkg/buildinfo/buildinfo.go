// Package buildinfo 提供构建期注入的版本信息。
//
// 构建时通过 -ldflags 注入，例如：
//
//	go build -ldflags "-X github.com/dengxinlin/iot-platform/pkg/buildinfo.Version=v1.2.3"
package buildinfo

import "runtime"

// 以下变量由构建脚本通过 -ldflags "-X ..." 注入；默认值用于本地开发。
// 这是全仓唯一允许的包级可变变量（链接期注入的需要），运行期禁止修改。
var (
	// Version 是语义化版本号或 git describe 结果。
	Version = "dev"
	// Commit 是构建所基于的 git 提交短哈希。
	Commit = "none"
	// BuildTime 是 UTC 构建时间（RFC3339）。
	BuildTime = "unknown"
)

// Info 描述一次构建的版本信息。
type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildTime string `json:"buildTime"`
	GoVersion string `json:"goVersion"`
}

// Get 返回当前进程的构建信息。
func Get() Info {
	return Info{
		Version:   Version,
		Commit:    Commit,
		BuildTime: BuildTime,
		GoVersion: runtime.Version(),
	}
}
